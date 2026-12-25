// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral custom type DDL handlers.
//!
//! - `CREATE TYPE <name> AS ENUM ('label1', 'label2', ...)`
//! - `CREATE TYPE <name> AS (<field1> <type1>, ...)`
//! - `DROP TYPE [IF EXISTS] <name>`
//! - `ALTER TYPE <name> ADD VALUE 'label'`
//! - `SHOW TYPES`
//!
//! Each handler runs the existence pre-check, the drop-protection scan, the
//! catalog propose + fallback apply, and the in-memory registry
//! register/unregister.
//!
//! A custom type belongs to one database and one tenant. Every check and
//! every write carries the session's `database_id`, matching the catalog key.
//! DROP TYPE is blocked when a collection of that database references the
//! type. Each type receives a stable u32 OID from the high-numbered range
//! (70000+) so pgwire clients see a recognisable type. The OID counter spans
//! every database: a client reads an OID as the identity of one type.
//!
//! No handler picks an OID. A `CREATE TYPE` proposes a record whose `oid` is
//! `0`, and the catalog assigns the value when the entry applies — on every
//! node, in one log order. Two nodes handling concurrent statements therefore
//! never hand one identity to two types.

use crate::control::catalog_entry::CatalogEntry;
use crate::control::catalog_overlay::visible_in_block;
use crate::control::metadata_proposer::{BatchOutcome, propose_catalog_batch_async};
use crate::control::server::shared::ddl::neutral::rewrite_propose::propose_rewrite;
use crate::control::server::shared::session::create_guard::CreateGuard;
use crate::control::server::shared::session::ddl_buffer;
use nodedb_types::DatabaseId;

use crate::control::server::response_shape::types::ColumnSpec;
use crate::control::server::response_shape::types::DdlColType;
use serde_json::{Map, Value as JsonValue};

use crate::control::security::catalog::{
    CompositeField, CustomTypeDef, StoredCustomType, UNASSIGNED_OID,
};
use crate::control::security::identity::{AuthenticatedIdentity, Role};
use crate::control::server::response_shape::types::ShapedRows;
use crate::control::server::shared::session::create_guard::CreateGuard;
use crate::control::state::SharedState;

use super::super::result::{DdlError, DdlResult};
use super::create_propose::{Created, propose_if_free};

/// Build a `DdlError` from a SQLSTATE code and message.
fn err(code: &str, msg: &str) -> DdlError {
    DdlError::new(code, msg)
}

/// Build a single-tag status result.
fn status(command: &str) -> Vec<DdlResult> {
    vec![DdlResult::Status {
        command: command.to_string(),
        rows_affected: None,
    }]
}

/// Require that the identity is superuser or tenant_admin.
///
/// It does NOT emit an audit record on denial and returns SQLSTATE 42501.
fn require_tenant_admin(identity: &AuthenticatedIdentity, action: &str) -> Result<(), DdlError> {
    if identity.is_superuser || identity.has_role(&Role::TenantAdmin) {
        Ok(())
    } else {
        Err(err(
            "42501",
            &format!("permission denied: only superuser or tenant_admin can {action}"),
        ))
    }
}

/// Handle `CREATE TYPE <name> AS ENUM ('label1', ...)`.
pub async fn create_enum_type(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    name: &str,
    labels: &[String],
) -> Result<Vec<DdlResult>, DdlError> {
    require_tenant_admin(identity, "create custom types")?;
    let tenant_id = identity.tenant_id.as_u64();
    let database_id_u64 = database_id.as_u64();

    if visible_type(state, database_id_u64, tenant_id, name).is_some() {
        return Err(err("42710", &format!("type '{name}' already exists")));
    }

    let created_at = current_epoch_secs()?;
    let stored = StoredCustomType {
        database_id: database_id_u64,
        tenant_id,
        name: name.to_string(),
        def: CustomTypeDef::Enum {
            labels: labels.to_vec(),
        },
        oid: UNASSIGNED_OID,
        created_at,
    };

    persist_new(state, stored).await?;

    Ok(status("CREATE TYPE"))
}

/// Handle `CREATE TYPE <name> AS (<field1> <type1>, ...)`.
pub async fn create_composite_type(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    name: &str,
    fields: &[(String, String)],
) -> Result<Vec<DdlResult>, DdlError> {
    require_tenant_admin(identity, "create custom types")?;
    let tenant_id = identity.tenant_id.as_u64();
    let database_id_u64 = database_id.as_u64();

    if visible_type(state, database_id_u64, tenant_id, name).is_some() {
        return Err(err("42710", &format!("type '{name}' already exists")));
    }

    let created_at = current_epoch_secs()?;
    let composite_fields: Vec<CompositeField> = fields
        .iter()
        .map(|(n, t)| CompositeField {
            name: n.clone(),
            type_name: t.clone(),
        })
        .collect();
    let stored = StoredCustomType {
        database_id: database_id_u64,
        tenant_id,
        name: name.to_string(),
        def: CustomTypeDef::Composite {
            fields: composite_fields,
        },
        oid: UNASSIGNED_OID,
        created_at,
    };

    persist_new(state, stored).await?;

    Ok(status("CREATE TYPE"))
}

/// The type `name`, as the open transaction sees it.
fn visible_type(
    state: &SharedState,
    database_id: u64,
    tenant_id: u64,
    name: &str,
) -> Option<StoredCustomType> {
    let committed = state.custom_type_registry.get(database_id, tenant_id, name);
    visible_in_block(committed, |entry| match entry {
        CatalogEntry::PutCustomType(stored)
            if stored.database_id == database_id
                && stored.tenant_id == tenant_id
                && stored.name == name =>
        {
            Some(Some((**stored).clone()))
        }
        CatalogEntry::DeleteCustomType {
            database_id: database,
            tenant_id: tenant,
            name: dropped,
        } if *database == database_id && *tenant == tenant_id && dropped == name => Some(None),
        _ => None,
    })
}

/// Whether `DROP TYPE` has a type to drop. `false` is the `IF EXISTS` skip. A
/// type that a collection schema names is refused.
fn droppable(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: u64,
    name: &str,
    if_exists: bool,
) -> Result<bool, DdlError> {
    if visible_type(state, database_id.as_u64(), tenant_id, name).is_none() {
        if if_exists {
            return Ok(false);
        }
        return Err(err("42704", &format!("type '{name}' does not exist")));
    }
    let referencing = find_referencing_collections(state, database_id, tenant_id, name)?;
    if !referencing.is_empty() {
        let list = referencing.join(", ");
        return Err(err(
            "2BP01",
            &format!("cannot drop type '{name}': it is referenced by collections: {list}"),
        ));
    }
    Ok(true)
}

/// Handle `DROP TYPE [IF EXISTS] <name>`.
pub async fn drop_type(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    name: &str,
    if_exists: bool,
) -> Result<Vec<DdlResult>, DdlError> {
    require_tenant_admin(identity, "drop custom types")?;
    let tenant_id = identity.tenant_id.as_u64();
    let database_id_u64 = database_id.as_u64();

    if !droppable(state, database_id, tenant_id, name, if_exists)? {
        return Ok(status("DROP TYPE"));
    }

    // The checks run again under the DDL preparation lock, so a collection
    // that took the type since the check above refuses the drop.
    let mut stopped: Option<Result<bool, DdlError>> = None;
    let batch = propose_catalog_batch_async(state, |_catalog| {
        match droppable(state, database_id, tenant_id, name, if_exists) {
            Ok(true) => Ok(vec![CatalogEntry::DeleteCustomType {
                database_id: database_id_u64,
                tenant_id,
                name: name.to_string(),
            }]),
            other => {
                stopped = Some(other);
                Ok(Vec::new())
            }
        }
    })
    .await
    .map_err(|e| DdlError::from_error_in_context("metadata propose", &e))?;
    match stopped {
        Some(Err(refusal)) => return Err(refusal),
        Some(Ok(_)) => return Ok(status("DROP TYPE")),
        None => {}
    }
    if matches!(batch.outcome, BatchOutcome::Buffered) {
        // COMMIT looks again for a collection that took the type since.
        let dropped = name.to_string();
        let guard = CreateGuard::new("type", name, move |state| {
            Ok(!find_referencing_collections(state, database_id, tenant_id, &dropped)?.is_empty())
        })
        .refusing_with(
            "40001",
            format!("another transaction gave a column the type '{name}'; retry the transaction"),
        )
        .observe_committed(state)?;
        ddl_buffer::attach_create_guard(batch.entries.len(), guard);
    }

    Ok(status("DROP TYPE"))
}

/// Handle `ALTER TYPE <name> ADD VALUE 'label'`.
pub async fn alter_type_add_value(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    type_name: &str,
    label: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    require_tenant_admin(identity, "alter custom types")?;
    let tenant_id = identity.tenant_id.as_u64();

    let database_id = database_id.as_u64();
    propose_rewrite(
        state,
        |_| Ok(visible_type(state, database_id, tenant_id, type_name)),
        err("42704", &format!("type '{type_name}' does not exist")),
        |stored| {
            let labels = match &mut stored.def {
                CustomTypeDef::Enum { labels } => labels,
                CustomTypeDef::Composite { .. } => {
                    return Err(err(
                        "42809",
                        &format!("type '{type_name}' is not an enum type"),
                    ));
                }
            };

            if labels.iter().any(|l| l == label) {
                return Err(err(
                    "42710",
                    &format!("enum label '{label}' already exists in type '{type_name}'"),
                ));
            }

            labels.push(label.to_string());
            Ok(Vec::new())
        },
        |stored| CatalogEntry::PutCustomType(Box::new(stored)),
    )
    .await?;

    Ok(status("ALTER TYPE"))
}

/// Columns of `show_types`.
pub(crate) const SHOW_TYPES_COLUMNS: &[ColumnSpec] = &[
    ColumnSpec::new("name", DdlColType::Text),
    ColumnSpec::new("kind", DdlColType::Text),
    ColumnSpec::new("definition", DdlColType::Text),
    ColumnSpec::new("oid", DdlColType::Text),
];

/// Handle `SHOW TYPES`.
///
/// Lists only the types of the session's database. A type of another database
/// is not resolvable here, so listing it misstates what a column can name.
pub fn show_types(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
) -> Result<Vec<DdlResult>, DdlError> {
    let tenant_id = identity.tenant_id.as_u64();
    let types = state
        .custom_type_registry
        .list_for_tenant(database_id.as_u64(), tenant_id);

    let columns = ColumnSpec::names(SHOW_TYPES_COLUMNS);

    let mut rows = Vec::with_capacity(types.len());
    for t in &types {
        let (kind, def_str) = type_summary(&t.def);
        let oid_str = t.oid.to_string();
        let mut row = Map::new();
        row.insert("name".to_string(), JsonValue::String(t.name.clone()));
        row.insert("kind".to_string(), JsonValue::String(kind));
        row.insert("definition".to_string(), JsonValue::String(def_str));
        row.insert("oid".to_string(), JsonValue::String(oid_str));
        rows.push(row);
    }

    Ok(vec![DdlResult::Rows(ShapedRows::text_rows(columns, rows))])
}

// ── Helpers ───────────────────────────────────────────────────────────────

/// Propose a new custom type, refused with 42710 when a type of that name is
/// visible under the DDL preparation lock.
async fn persist_new(state: &SharedState, stored: StoredCustomType) -> Result<(), DdlError> {
    let (database_id, tenant_id, name) =
        (stored.database_id, stored.tenant_id, stored.name.clone());
    let entry = crate::control::catalog_entry::CatalogEntry::PutCustomType(Box::new(stored));
    let guard = CreateGuard::new("type", name.clone(), {
        let name = name.clone();
        move |state| Ok(visible_type(state, database_id, tenant_id, &name).is_some())
    });
    let created = propose_if_free(state, entry, guard).await?;
    if created == Created::Taken {
        return Err(err("42710", &format!("type '{name}' already exists")));
    }
    Ok(())
}

/// Scan the collection schemas of one database for references to `type_name`.
///
/// Collections store field definitions as `(field_name, type_name)` pairs in `fields`.
/// A type is "referenced" when any field's type name matches `type_name`.
fn find_referencing_collections(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: u64,
    type_name: &str,
) -> Result<Vec<String>, DdlError> {
    let catalog = state.credentials.catalog();
    let collections = catalog
        .load_collections_for_tenant(database_id, tenant_id)
        .map_err(|e| DdlError::from_error_in_context("catalog scan", &e))?;
    let mut referencing = Vec::new();
    for coll in &collections {
        if coll
            .fields
            .iter()
            .any(|(_field, ty)| ty.eq_ignore_ascii_case(type_name))
        {
            referencing.push(coll.name.clone());
        }
    }
    Ok(referencing)
}

fn current_epoch_secs() -> Result<u64, DdlError> {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .map_err(|_| DdlError::internal("system clock error"))
}

fn type_summary(def: &CustomTypeDef) -> (String, String) {
    match def {
        CustomTypeDef::Enum { labels } => ("enum".to_string(), labels.join(", ")),
        CustomTypeDef::Composite { fields } => {
            let defs: Vec<String> = fields
                .iter()
                .map(|f| format!("{} {}", f.name, f.type_name))
                .collect();
            ("composite".to_string(), defs.join(", "))
        }
    }
}

#[cfg(test)]
#[path = "custom_type_tests.rs"]
mod tests;
