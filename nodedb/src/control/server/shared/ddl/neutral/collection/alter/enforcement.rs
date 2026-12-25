// SPDX-License-Identifier: BUSL-1.1

//! `ALTER COLLECTION ... SET {RETENTION,LEGAL_HOLD,APPEND_ONLY,LAST_VALUE_CACHE}`
//! — non-schema enforcement knobs propagated through `CatalogEntry::PutCollection`.
//!
//! The result type is the protocol-neutral [`DdlResult`] / [`DdlError`]. The
//! retention-period validation, legal-hold add/remove bookkeeping,
//! append-only / last-value-cache guards, the record rewrite, and
//! the `schema_version` bump run here, and the command tag is
//! `ALTER COLLECTION`.

use nodedb_types::DatabaseId;

use crate::control::security::catalog::StoredCollection;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::ddl::neutral::rewrite_propose::rewrite_collection;
use crate::control::server::shared::ddl::result::{DdlError, DdlResult};
use crate::control::state::SharedState;

use super::support::{err, load_active_collection, status};

/// ALTER COLLECTION <name> SET RETENTION = '<value>'
pub(super) async fn alter_collection_set_retention(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    name: &str,
    value: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    let tenant_id = identity.tenant_id.as_u64();
    let coll = load_active_collection(state, database_id, tenant_id, name)?;

    crate::data::executor::enforcement::retention::parse_retention_period(value)
        .map_err(|e| err("22023", e.to_string()))?;

    persist_and_bump(state, &coll, |coll| {
        coll.retention_period = Some(value.to_string());
        Ok(())
    })
    .await
}

/// ALTER COLLECTION <name> SET LEGAL_HOLD = TRUE|FALSE TAG '<tag>'
pub(super) async fn alter_collection_set_legal_hold(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    name: &str,
    enabled: bool,
    tag: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    let tenant_id = identity.tenant_id.as_u64();
    let coll = load_active_collection(state, database_id, tenant_id, name)?;

    persist_and_bump(state, &coll, |coll| {
        if enabled {
            if coll.legal_holds.iter().any(|h| h.tag == tag) {
                return Err(err(
                    "23505",
                    format!("legal hold tag '{tag}' already exists on {name}"),
                ));
            }
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as u64;
            coll.legal_holds
                .push(crate::control::security::catalog::LegalHold {
                    tag: tag.to_string(),
                    created_at: now,
                    created_by: identity.username.clone(),
                });
        } else {
            let before = coll.legal_holds.len();
            coll.legal_holds.retain(|h| h.tag != tag);
            if coll.legal_holds.len() == before {
                return Err(err(
                    "42704",
                    format!("legal hold tag '{tag}' not found on {name}"),
                ));
            }
        }
        Ok(())
    })
    .await
}

/// ALTER COLLECTION <name> SET APPEND_ONLY
pub(super) async fn alter_collection_set_append_only(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    name: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    let tenant_id = identity.tenant_id.as_u64();
    let coll = load_active_collection(state, database_id, tenant_id, name)?;

    persist_and_bump(state, &coll, |coll| {
        if coll.append_only {
            return Err(err(
                "42710",
                format!("collection '{name}' is already append-only"),
            ));
        }
        coll.append_only = true;
        Ok(())
    })
    .await
}

/// ALTER COLLECTION <name> SET LAST_VALUE_CACHE = TRUE|FALSE
pub(super) async fn alter_collection_set_last_value_cache(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    name: &str,
    enabled: bool,
) -> Result<Vec<DdlResult>, DdlError> {
    let tenant_id = identity.tenant_id.as_u64();
    let coll = load_active_collection(state, database_id, tenant_id, name)?;

    if !coll.collection_type.is_timeseries() {
        return Err(err(
            "42809",
            format!("'{name}' is not a timeseries collection"),
        ));
    }
    persist_and_bump(state, &coll, |coll| {
        coll.lvc_enabled = enabled;
        Ok(())
    })
    .await
}

async fn persist_and_bump(
    state: &SharedState,
    seen: &StoredCollection,
    edit: impl FnOnce(&mut StoredCollection) -> Result<(), DdlError> + Send,
) -> Result<Vec<DdlResult>, DdlError> {
    rewrite_collection(state, seen, |row| edit(row).map(|()| Vec::new())).await?;
    state.schema_version.bump();
    Ok(status("ALTER COLLECTION"))
}
