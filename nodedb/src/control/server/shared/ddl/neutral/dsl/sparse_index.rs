// SPDX-License-Identifier: BUSL-1.1

//! `CREATE SPARSE INDEX` DSL handler.

use crate::control::security::catalog::{IndexKind, StoredIndexRecord};
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::ddl::index_registry::{
    IndexRegistration, index_name_holder, index_record_entry,
};
use crate::control::state::SharedState;
use crate::types::DatabaseId;

use super::super::super::result::{DdlError, DdlResult};
use super::super::index_create::{IndexCreate, KindCheck, propose_new_index, unexpected_block};
use super::options::{ColumnMode, HeaderSpec, IndexStatement, NameMode, parse_index_statement};
use super::support::ddl_err;

const CONTEXT: &str = "CREATE SPARSE INDEX";
const LEADING: &[&str] = &["CREATE", "SPARSE", "INDEX"];

const SYNTAX: &str = "CREATE SPARSE INDEX [IF NOT EXISTS] [<name>] ON <collection> [(<field>)]";

/// Substituted by the parser when the statement names no index.
const PLACEHOLDER_NAME: &str = "_auto_sparse";

const HEADER: HeaderSpec = HeaderSpec {
    name: NameMode::Optional {
        fallback: PLACEHOLDER_NAME,
    },
    columns: ColumnMode::AtMostOne,
    syntax: SYNTAX,
};

/// The field a sparse index covers when the statement names none.
const DEFAULT_FIELD: &str = "_sparse";

/// `CREATE SPARSE INDEX [IF NOT EXISTS] [<name>] ON <collection> [(<field>)]`
pub async fn create_sparse_index(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    sql: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    crate::control::server::shared::ddl::neutral::object_permission::require_create_permission(
        state,
        identity,
        database_id,
        "sparse indexes",
    )?;
    // This surface carries no options, so any trailing token is a statement
    // the handler does not implement rather than one it can ignore.
    let stmt = parse_index_statement(sql, LEADING, &HEADER, &[], CONTEXT)?;

    let index_name = &stmt.header.name;
    let collection = &stmt.header.collection;
    let field = match stmt.header.column() {
        "" => DEFAULT_FIELD,
        named => named,
    };
    let tenant_id = identity.tenant_id;

    let parent = super::support::ensure_index_target_supported(
        state,
        database_id,
        tenant_id,
        collection,
        CONTEXT,
    )?;

    // The parser substitutes a placeholder when the name is omitted; a
    // tenant-global placeholder will collide across collections and leave
    // only one of them droppable, so it resolves per collection and field.
    let index_name = if index_name == PLACEHOLDER_NAME {
        format!("{collection}_{field}_sparse_idx")
    } else {
        index_name.clone()
    };
    if let Some(taken) = index_name_holder(state, database_id, tenant_id, &index_name, CONTEXT)? {
        return name_taken(&stmt, &index_name, &taken);
    }

    let registration = IndexRegistration {
        database_id,
        tenant_id,
        name: &index_name,
        kind: IndexKind::Sparse,
        collection,
        fields: vec![field.to_string()],
        state: crate::control::security::catalog::IndexRecordState::Ready,
        parent,
    };
    match propose_new_index(
        state,
        &registration,
        index_record_entry(&registration),
        &identity.username,
        Vec::new(),
        KindCheck::None,
        CONTEXT,
    )
    .await?
    {
        IndexCreate::Created => {}
        IndexCreate::NameTaken(taken) => return name_taken(&stmt, &index_name, &taken),
        IndexCreate::Blocked => return Err(unexpected_block(CONTEXT, &index_name)),
    }

    state.audit_record(
        crate::control::security::audit::AuditEvent::AdminAction,
        Some(tenant_id),
        &identity.username,
        &format!("created sparse index '{index_name}' on '{collection}' ({field})"),
    );

    Ok(vec![DdlResult::Status {
        command: CONTEXT.to_string(),
        rows_affected: None,
    }])
}

/// The reply to a create whose index name is live: success under
/// `IF NOT EXISTS` for an index of this kind, an error otherwise.
fn name_taken(
    stmt: &IndexStatement,
    index_name: &str,
    taken: &StoredIndexRecord,
) -> Result<Vec<DdlResult>, DdlError> {
    if stmt.header.if_not_exists && taken.kind == IndexKind::Sparse {
        return Ok(vec![DdlResult::Status {
            command: CONTEXT.to_string(),
            rows_affected: None,
        }]);
    }
    Err(ddl_err(
        "42710",
        format!(
            "{CONTEXT}: index '{index_name}' already exists on '{}' ({})",
            taken.collection,
            taken.kind.display_type()
        ),
    ))
}

#[cfg(test)]
#[path = "sparse_index_tests.rs"]
mod tests;
