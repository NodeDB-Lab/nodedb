// SPDX-License-Identifier: BUSL-1.1

//! `DROP [<KIND>] INDEX [IF EXISTS] <name>`.
//!
//! The name is resolved in the catalog index registry, which every
//! `CREATE ... INDEX` path registers into, so an index that `SHOW INDEXES`
//! lists is an index this statement can drop — whatever engine backs it.
//! Three outcomes, and no others:
//!
//! - the name resolves: the kind's own teardown runs, and only if it
//!   succeeds are the registry and ownership rows removed;
//! - the name does not resolve: `42704`, or a no-op when `IF EXISTS` is
//!   given;
//! - the name resolves to a different kind than a qualified statement asked
//!   for: `42809`, naming the kind it actually is.
//!
//! Reporting success without removing anything is not one of them, for
//! every kind including `Secondary`.

use crate::control::security::audit::AuditEvent;
use crate::control::security::catalog::{IndexKind, IndexRecordState, StoredIndexRecord};
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::session::ddl_buffer;
use crate::control::server::shared::session::ddl_effect::DeferredDdlEffect;
use crate::control::state::SharedState;
use crate::types::DatabaseId;

use super::super::super::super::result::{DdlError, DdlResult};
use super::commit::err;

/// Parsed `DROP INDEX` request.
#[derive(Clone, Copy)]
pub struct DropIndexRequest<'a> {
    pub index_name: &'a str,
    pub if_exists: bool,
    /// Kind qualifier from `DROP VECTOR|FULLTEXT|SPATIAL|SPARSE INDEX`.
    /// `None` for the unqualified `DROP INDEX`, which accepts any kind.
    pub kind: Option<IndexKind>,
    pub database_id: DatabaseId,
}

/// The command tag reported for a request, matching the spelling used.
fn command_tag(kind: Option<IndexKind>) -> String {
    match kind.and_then(|k| k.drop_keyword()) {
        Some(keyword) => format!("DROP {keyword} INDEX"),
        None => "DROP INDEX".to_string(),
    }
}

/// DROP [VECTOR|FULLTEXT|SPATIAL|SPARSE] INDEX [IF EXISTS] <name>
pub async fn drop_index(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    req: &DropIndexRequest<'_>,
) -> Result<Vec<DdlResult>, DdlError> {
    let DropIndexRequest {
        index_name,
        if_exists,
        kind,
        database_id,
    } = *req;
    if index_name.is_empty() {
        return Err(err("42601", "syntax: DROP INDEX [IF EXISTS] <name>"));
    }
    let tenant_id = identity.tenant_id;
    let tag = command_tag(kind);

    let record = state
        .credentials
        .catalog()
        .get_index_record(database_id.as_u64(), tenant_id.as_u64(), index_name)
        .map_err(|e| DdlError::from_error(&e))?
        // An index whose collection is soft-deleted is not listed and cannot
        // be dropped on its own: the collection owns its lifecycle, and
        // UNDROP must bring it back intact.
        .filter(StoredIndexRecord::is_visible);

    let Some(record) = record else {
        if if_exists {
            return Ok(vec![DdlResult::Status {
                command: tag,
                rows_affected: None,
            }]);
        }
        return Err(err("42704", format!("index '{index_name}' does not exist")));
    };

    if let Some(requested) = kind
        && requested != record.kind
    {
        return Err(err(
            "42809",
            format!(
                "index '{index_name}' is a {} index, not a {} index",
                record.kind.display_type(),
                requested.display_type()
            ),
        ));
    }

    // Ownership check against the row this index's kind files under.
    let is_owner = state
        .permissions
        .get_owner(
            record.kind.owner_object_type(),
            database_id.as_u64(),
            tenant_id,
            index_name,
        )
        .as_deref()
        == Some(&identity.username);

    if !is_owner
        && !identity.is_superuser
        && !identity.has_role(&crate::control::security::identity::Role::TenantAdmin)
    {
        return Err(err(
            "42501",
            "permission denied: must be index owner or admin",
        ));
    }

    let in_transaction = ddl_buffer::is_active();
    if !in_transaction {
        // The engine teardown precedes the catalog entries, so the catalog
        // chokepoint comes too late to refuse it.
        super::super::super::audit_intent::record_action_intent(
            state,
            identity,
            Some(tenant_id),
            &format!("DROP INDEX {index_name} ON {}", record.collection),
        )?;
    }

    if record.kind == IndexKind::FullText {
        drop_text_index(state, &record, database_id, tenant_id).await?;
    } else {
        drop_other_index(state, &record, database_id, tenant_id, in_transaction).await?;
    }

    state.audit_record(
        AuditEvent::AdminAction,
        Some(tenant_id),
        &identity.username,
        &format!(
            "dropped {} index '{index_name}' on '{}'",
            record.kind.display_type(),
            record.collection
        ),
    );

    Ok(vec![DdlResult::Status {
        command: tag,
        rows_affected: None,
    }])
}

/// Drop a full-text index: mark its record `Dropping`, then rebuild the
/// collection's text without its fields before the record leaves.
///
/// An error leaves the record `Dropping`, and the statement returns it. A
/// retried `DROP INDEX` runs the remaining steps again. Inside an explicit
/// transaction the mark is buffered and the rest waits for COMMIT. See
/// [`super::text_drop`].
async fn drop_text_index(
    state: &SharedState,
    record: &StoredIndexRecord,
    database_id: DatabaseId,
    tenant_id: crate::types::TenantId,
) -> Result<(), DdlError> {
    // Inside a transaction, always buffer the Dropping mark so defer_effect
    // attaches TextIndexDrop to this statement instead of an earlier entry or
    // executing immediately on an empty buffer.
    if record.state != IndexRecordState::Dropping || ddl_buffer::is_active() {
        super::super::super::super::index_registry::propose_index_dropping(state, record).await?;
    }
    let deferred = ddl_buffer::defer_effect(DeferredDdlEffect::TextIndexDrop {
        tenant_id,
        database_id,
        collection: record.collection.clone(),
        index_name: record.name.clone(),
    });
    if deferred {
        return Ok(());
    }
    super::text_drop::finish_text_index_drop(
        state,
        tenant_id,
        database_id,
        &record.collection,
        &record.name,
    )
    .await
}

/// Drop an index of any kind but full-text.
///
/// Autocommit: engine and kind-specific catalog state first. If any of it
/// survives, the identity record survives with it so the drop can be
/// retried. Inside an explicit transaction every entry is buffered and the
/// engine teardown waits for COMMIT, so the records are buffered first and
/// the teardown's deferred effects ride on this statement's own entries: a
/// ROLLBACK TO SAVEPOINT then discards them together.
async fn drop_other_index(
    state: &SharedState,
    record: &StoredIndexRecord,
    database_id: DatabaseId,
    tenant_id: crate::types::TenantId,
    in_transaction: bool,
) -> Result<(), DdlError> {
    if !in_transaction {
        super::teardown::teardown(state, record, database_id, tenant_id).await?;
    }

    // The teardown is keyed by the name, the kind and the collection, and for a
    // vector index by the column. The record of the index it reached goes.
    let removed = super::super::super::super::index_registry::propose_index_removal(
        state,
        database_id,
        tenant_id,
        &record.name,
        |current| {
            current.kind == record.kind
                && current.collection == record.collection
                && (record.kind != IndexKind::Vector || current.fields == record.fields)
        },
    )
    .await?;

    if in_transaction {
        // With no entry of its own, the statement has nothing to defer the
        // teardown on.
        if !removed {
            return Err(err(
                "42704",
                format!("index '{}' does not exist", record.name),
            ));
        }
        super::teardown::teardown(state, record, database_id, tenant_id).await?;
    }
    Ok(())
}
