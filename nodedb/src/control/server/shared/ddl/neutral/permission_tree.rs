// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral DDL handlers for permission tree management.
//!
//! ```sql
//! ALTER COLLECTION documents SET PERMISSION_TREE = '{
//!   "resource_column": "id",
//!   "graph_index": "resource_tree",
//!   "permission_table": "permissions"
//! }';
//!
//! ALTER COLLECTION documents DROP PERMISSION_TREE;
//! ```
//!
//! Both statements act on the named collection of the session's database.
//! The permission table resolves in that same database.

use nodedb_sql::parser::preprocess::lex::find_ascii_case_insensitive;
use nodedb_types::DatabaseId;

use crate::control::catalog_entry::persist_collection_replicated;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::security::permission_tree::TreeKey;
use crate::control::security::permission_tree::types::PermissionTreeDef;
use crate::control::server::shared::ddl::sql_parse::parse_ident_token;
use crate::control::state::SharedState;

use super::super::result::{DdlError, DdlResult};

/// Construct a [`DdlError`] from a SQLSTATE code and a message.
fn err(sqlstate: &str, message: impl Into<String>) -> DdlError {
    DdlError::new(sqlstate, message)
}

/// Build a single-tag status result.
fn status(command: impl Into<String>) -> Vec<DdlResult> {
    vec![DdlResult::Status {
        command: command.into(),
        rows_affected: None,
    }]
}

/// ALTER COLLECTION <name> SET PERMISSION_TREE = '<json>'
pub async fn set_permission_tree(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    sql: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    crate::control::server::shared::ddl::neutral::object_permission::require_tenant_wide(
        state,
        identity,
        database_id,
        "change permission trees",
    )?;
    // Extract collection name: between "ALTER COLLECTION " and " SET PERMISSION_TREE".
    let start = "ALTER COLLECTION ".len();
    let end = find_ascii_case_insensitive(sql, " SET PERMISSION_TREE")
        .ok_or_else(|| err("42601", "expected SET PERMISSION_TREE"))?;
    let coll_slice = sql.get(start..end).ok_or_else(|| {
        err(
            "42601",
            "expected collection name before SET PERMISSION_TREE",
        )
    })?;
    let collection = parse_ident_token(coll_slice.trim())?;

    // Extract JSON: everything after '=' trimmed, between single quotes.
    let after_kw = sql
        .get(end..)
        .ok_or_else(|| err("42601", "expected '=' after SET PERMISSION_TREE"))?;
    let eq_pos = after_kw
        .find('=')
        .ok_or_else(|| err("42601", "expected '=' after SET PERMISSION_TREE"))?;
    let json_part = after_kw
        .get(eq_pos + 1..)
        .ok_or_else(|| err("42601", "expected PERMISSION_TREE JSON value"))?
        .trim();
    let json_str = json_part
        .strip_prefix('\'')
        .and_then(|s| s.strip_suffix('\''))
        .unwrap_or(json_part);

    let def: PermissionTreeDef = sonic_rs::from_str(json_str)
        .map_err(|e| err("42601", format!("invalid PERMISSION_TREE JSON: {e}")))?;

    def.validate()
        .map_err(|e| err("42601", format!("invalid PERMISSION_TREE: {e}")))?;

    let tenant_id = identity.tenant_id;

    // Verify collection exists.
    let catalog = state.credentials.catalog();
    let mut coll = catalog
        .get_collection(database_id, tenant_id.as_u64(), &collection)
        .map_err(|e| DdlError::from_error(&e))?
        .ok_or_else(|| err("42P01", format!("collection '{collection}' does not exist")))?;

    if !coll.is_active {
        return Err(err(
            "42P01",
            format!("collection '{collection}' is not active"),
        ));
    }
    if !coll.collection_type.is_document() {
        return Err(err(
            "0A000",
            format!(
                "PERMISSION_TREE requires document collections; '{collection}' is a {} collection",
                coll.collection_type.as_str()
            ),
        ));
    }

    let perm_coll = catalog
        .get_collection(database_id, tenant_id.as_u64(), &def.permission_table)
        .map_err(|e| DdlError::from_error(&e))?
        .ok_or_else(|| {
            err(
                "42P01",
                format!("permission table '{}' does not exist", def.permission_table),
            )
        })?;
    if !perm_coll.is_active {
        return Err(err(
            "42P01",
            format!("permission table '{}' is not active", def.permission_table),
        ));
    }
    if !perm_coll.collection_type.is_document() {
        return Err(err(
            "0A000",
            format!(
                "PERMISSION_TREE requires document collections; permission table '{}' is a {} \
                 collection",
                def.permission_table,
                perm_coll.collection_type.as_str()
            ),
        ));
    }

    // Serialize and persist.
    let def_json = sonic_rs::to_string(&def)
        .map_err(|e| DdlError::internal(format!("serialize PERMISSION_TREE: {e}")))?;
    coll.permission_tree_def = Some(def_json);
    persist_collection_replicated(state, &coll)
        .await
        .map_err(|e| DdlError::from_error(&e))?;

    let key = TreeKey::new(database_id, tenant_id.as_u64(), collection.clone());
    let sources = [
        key.clone(),
        key.scope.collection(def.permission_table.clone()),
    ];

    // Update in-memory cache.
    state
        .permission_cache
        .write()
        .await
        .register_tree_def(key, def);

    // Rows already in the sources are grants and edges too. Hold the
    // acknowledgement until every lease holder covers each source group
    // through its current commit.
    source_group_barrier(state, &sources)
        .await
        .map_err(|e| DdlError::from_error(&e))?;

    // Audit.
    state.audit_record(
        crate::control::security::audit::AuditEvent::AdminAction,
        Some(tenant_id),
        &identity.username,
        &format!("SET PERMISSION_TREE on '{collection}'"),
    );

    Ok(status("ALTER COLLECTION"))
}

/// Barrier on every Raft group homing one of `sources`, at a read index
/// taken now.
async fn source_group_barrier(state: &SharedState, sources: &[TreeKey]) -> crate::Result<()> {
    let timing = crate::control::security::auth_lease::barrier::lease_timing(state)?;
    let mut targets: Vec<nodedb_cluster::GroupCoverage> = Vec::new();
    for source in sources {
        let group_id = crate::control::security::auth_fence::cluster::group_of_vshard(
            state,
            source.vshard().as_u32(),
        )?;
        if targets.iter().any(|target| target.group_id == group_id) {
            continue;
        }
        let through = crate::control::security::auth_fence::cluster::confirmed_read_index(
            state,
            group_id,
            timing.lease,
        )
        .await?;
        targets.push(nodedb_cluster::GroupCoverage { group_id, through });
    }
    crate::control::security::auth_lease::authorization_barrier(
        state,
        targets,
        crate::control::server::shared::session::StatementDeadline::barrier_of_statement(state),
    )
    .await
}

/// ALTER COLLECTION <name> DROP PERMISSION_TREE
pub async fn drop_permission_tree(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    sql: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    crate::control::server::shared::ddl::neutral::object_permission::require_tenant_wide(
        state,
        identity,
        database_id,
        "change permission trees",
    )?;
    let start = "ALTER COLLECTION ".len();
    let end = find_ascii_case_insensitive(sql, " DROP PERMISSION_TREE")
        .ok_or_else(|| err("42601", "expected DROP PERMISSION_TREE"))?;
    let coll_slice = sql.get(start..end).ok_or_else(|| {
        err(
            "42601",
            "expected collection name before DROP PERMISSION_TREE",
        )
    })?;
    let collection = parse_ident_token(coll_slice.trim())?;

    let tenant_id = identity.tenant_id;

    let catalog = state.credentials.catalog();
    let mut coll = catalog
        .get_collection(database_id, tenant_id.as_u64(), &collection)
        .map_err(|e| DdlError::from_error(&e))?
        .ok_or_else(|| err("42P01", format!("collection '{collection}' does not exist")))?;

    coll.permission_tree_def = None;
    persist_collection_replicated(state, &coll)
        .await
        .map_err(|e| DdlError::from_error(&e))?;

    // Update in-memory cache.
    state
        .permission_cache
        .write()
        .await
        .unregister_tree_def(&TreeKey::new(
            database_id,
            tenant_id.as_u64(),
            collection.clone(),
        ));

    state.audit_record(
        crate::control::security::audit::AuditEvent::AdminAction,
        Some(tenant_id),
        &identity.username,
        &format!("DROP PERMISSION_TREE on '{collection}'"),
    );

    Ok(status("ALTER COLLECTION"))
}

/// Governed collection names of active permission trees in `(database_id, tenant_id)`
/// that reference `collection` either as the governed collection itself or as
/// `permission_table`.
pub(crate) fn find_active_permission_tree_dependents(
    catalog: &crate::control::security::catalog::SystemCatalog,
    database_id: DatabaseId,
    tenant_id: u64,
    collection: &str,
) -> crate::Result<Vec<String>> {
    let mut dependents = Vec::new();
    for coll in catalog.load_collections_for_tenant(database_id, tenant_id)? {
        if !coll.is_active {
            continue;
        }
        let Some(ref raw_def) = coll.permission_tree_def else {
            continue;
        };
        let Ok(def) = sonic_rs::from_str::<PermissionTreeDef>(raw_def) else {
            if coll.name == collection {
                dependents.push(coll.name);
            }
            continue;
        };
        if coll.name == collection || def.permission_table == collection {
            dependents.push(coll.name);
        }
    }
    dependents.sort();
    dependents.dedup();
    Ok(dependents)
}
