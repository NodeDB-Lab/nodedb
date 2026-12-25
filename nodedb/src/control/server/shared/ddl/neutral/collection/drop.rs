// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral DROP COLLECTION DDL.
//!
//! Supported forms (tokens are case-insensitive; `COLLECTION` and
//! `TABLE` are accepted as synonyms — both route through the parser
//! to `NodedbStatement::DropCollection` and land here):
//!
//! - `DROP { COLLECTION | TABLE } [IF EXISTS] <name>` — soft-delete
//!   (flip `is_active`). `IF EXISTS` makes the missing-target case a
//!   silent success instead of `42P01`.
//! - `DROP { COLLECTION | TABLE } [IF EXISTS] <name> PURGE` — hard-delete
//!   via `CatalogEntry::PurgeCollection`. Requires admin. `IF EXISTS`
//!   makes the already-purged case a silent success.
//! - `DROP { COLLECTION | TABLE } [IF EXISTS] <name> CASCADE [FORCE]`
//!   — accept the keyword; the recursive dependent enumeration lives
//!   in the apply path. Until the enumerator lands, handlers reject
//!   with a clear "dependents must be dropped individually" message
//!   rather than silently succeeding.
//!
//! The handler takes typed parsed arguments rather than the raw `parts`
//! slice so the `IF EXISTS` and spelling-synonym contracts cannot be
//! lost by an off-by-one index into the tokens.
//!
//! The catalog (propose + single-node fallback), cascade dependent
//! enumeration, soft vs hard delete, implicit-sequence sweep, and audit pair
//! run here. The result is the protocol-neutral `DdlResult` / `DdlError`.

use nodedb_types::DatabaseId;

use crate::control::catalog_entry::CatalogEntry;
use crate::control::metadata_proposer::{BatchOutcome, propose_catalog_batch_async};
use crate::control::security::audit::AuditEvent;
use crate::control::security::catalog::SystemCatalog;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::session::create_guard::CreateGuard;
use crate::control::server::shared::session::ddl_buffer;
use crate::control::state::SharedState;

use super::super::super::result::{DdlError, DdlResult};

fn err(sqlstate: &str, message: impl Into<String>) -> DdlError {
    DdlError::new(sqlstate, message)
}

/// Parsed `DROP COLLECTION` request. A struct (rather than positional
/// bools) because the parameter count crosses seven once `database_id`
/// is threaded through for non-default-database DDL.
#[derive(Clone, Copy)]
pub struct DropCollectionRequest<'a> {
    pub name: &'a str,
    pub if_exists: bool,
    pub purge: bool,
    pub cascade: bool,
    pub cascade_force: bool,
    pub database_id: DatabaseId,
}

/// DROP { COLLECTION | TABLE } [IF EXISTS] <name> [PURGE] [CASCADE [FORCE]]
///
/// All fields arrive pre-parsed from `NodedbStatement::DropCollection`:
/// - `name`: collection, decoded by the parser via `check_identifier`
///   (a quoted name keeps its case, a bare name lowercases).
/// - `if_exists`: suppress `42P01` when the target does not exist.
/// - `purge`: hard-delete via `PurgeCollection` (admin only).
/// - `cascade` / `cascade_force`: reject for now (atomic batched
///   propose path not landed).
///
/// Security invariant: `IF EXISTS` does not bypass authz. A caller
/// without ownership or admin rights gets `42501` (permission denied)
/// regardless of whether the target actually exists — this prevents
/// using error-code differences to probe collection existence.
pub async fn drop_collection(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    req: &DropCollectionRequest<'_>,
) -> Result<Vec<DdlResult>, DdlError> {
    let DropCollectionRequest {
        name,
        purge,
        database_id,
        ..
    } = *req;
    let tenant_id = identity.tenant_id;
    let done = || {
        vec![DdlResult::Status {
            command: "DROP COLLECTION".to_string(),
            rows_affected: None,
        }]
    };
    if decide(state, identity, req)? == Decision::AlreadyGone {
        return Ok(done());
    }

    // Best-effort operator trail: this row is buffered and can be lost in a
    // crash. The durable record is the proposer's `ActionIntent` row, which
    // syncs before the propose below and refuses the statement if it fails.
    let action = if purge {
        format!("requested purge of collection '{name}'")
    } else {
        format!("requested drop of collection '{name}'")
    };
    state.audit_record(
        AuditEvent::AdminAction,
        Some(tenant_id),
        &identity.username,
        &action,
    );

    // Propose the drop through the metadata raft group. The applier
    // on every node decodes the entry, performs the appropriate
    // mutation, and (for PurgeCollection) triggers the async
    // storage-reclaim dispatch on every node symmetrically.
    let entry = if purge {
        CatalogEntry::PurgeCollection {
            database_id: database_id.as_u64(),
            tenant_id: tenant_id.as_u64(),
            name: name.to_string(),
            // Frozen by the proposer's stamp.
            target_descriptor_version: 0,
            target_hlc: nodedb_types::Hlc::ZERO,
        }
    } else {
        CatalogEntry::DeactivateCollection {
            database_id: database_id.as_u64(),
            tenant_id: tenant_id.as_u64(),
            name: name.to_string(),
            // Sentinel: the proposer freezes the real version and HLC through
            // `descriptor_stamp::stamp` before the entry is replicated.
            descriptor_version: 0,
            modification_hlc: nodedb_types::Hlc::ZERO,
        }
    };
    // The checks run again under the DDL preparation lock: a trigger or a view
    // created since the check above refuses the drop. The sequences of the
    // collection's SERIAL columns leave in the same batch.
    let mut stopped: Option<Result<Decision, DdlError>> = None;
    let batch = propose_catalog_batch_async(state, |catalog| match decide(state, identity, req) {
        Ok(Decision::Drop) => {
            let mut entries = vec![entry];
            entries.extend(owned_sequence_deletes(
                catalog,
                database_id,
                tenant_id.as_u64(),
                name,
            )?);
            Ok(entries)
        }
        other => {
            stopped = Some(other);
            Ok(Vec::new())
        }
    })
    .await
    .map_err(|error| DdlError::from_error(&error))?;
    match stopped {
        Some(Err(refusal)) => return Err(refusal),
        Some(Ok(_)) => return Ok(done()),
        None => {}
    }
    let log_index = match batch.outcome {
        BatchOutcome::Replicated { log_index } => log_index,
        BatchOutcome::Buffered => {
            guard_buffered_drop(
                state,
                database_id,
                tenant_id.as_u64(),
                name,
                batch.entries.len(),
            )?;
            0
        }
        BatchOutcome::Empty => 0,
    };

    // Emit a second audit record with the completion status so the
    // intent + outcome pair is visible to auditors. If the process
    // dies after propose returned but before this line, the pre-propose
    // intent record alone is enough to reconstruct the history.
    let completion = if purge {
        format!("purged collection '{name}' (log_index={log_index})")
    } else {
        format!("dropped collection '{name}' (log_index={log_index})")
    };
    state.audit_record(
        AuditEvent::AdminAction,
        Some(tenant_id),
        &identity.username,
        &completion,
    );

    Ok(done())
}

/// Have COMMIT look for dependents again. One that another session created
/// after the statement refuses the block. One this block drops itself was
/// there at the statement, so it does not.
fn guard_buffered_drop(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: u64,
    name: &str,
    buffered: usize,
) -> Result<(), DdlError> {
    let collection = name.to_string();
    let guard = CreateGuard::new("collection", name, move |state| {
        Ok(!blocking_dependents(state, database_id, tenant_id, &collection)?.is_empty())
    })
    .refusing_with(
        "40001",
        format!(
            "another transaction created an object that depends on collection '{name}'; \
             retry the transaction"
        ),
    )
    .observe_committed(state)?;
    ddl_buffer::attach_create_guard(buffered, guard);
    Ok(())
}

/// The objects a bare drop of `name` would orphan. The sequences of its
/// SERIAL columns leave with it, so they do not count.
fn blocking_dependents(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: u64,
    name: &str,
) -> Result<Vec<crate::control::cascade::Dependent>, DdlError> {
    let mut visited = std::collections::HashSet::new();
    let mut dependents = crate::control::cascade::collect_dependents(
        state.credentials.catalog(),
        database_id,
        tenant_id,
        name,
        &mut visited,
    )
    .map_err(|e| DdlError::from_error(&e))?;
    dependents.retain(|d| d.kind != crate::control::cascade::DependentKind::Sequence);
    Ok(dependents)
}

/// What a `DROP COLLECTION` does to its target.
#[derive(Debug, PartialEq, Eq)]
enum Decision {
    /// The target is dropped or purged.
    Drop,
    /// The target is gone already, and the statement succeeds.
    AlreadyGone,
}

/// Every check of the statement, on the catalog as it stands. The caller runs
/// it for the fast answer, and again under the DDL preparation lock.
fn decide(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    req: &DropCollectionRequest<'_>,
) -> Result<Decision, DdlError> {
    let DropCollectionRequest {
        name,
        if_exists,
        purge,
        cascade,
        cascade_force,
        database_id,
    } = *req;
    let tenant_id = identity.tenant_id;

    // Check ownership or admin before inspecting dependents or existence so
    // unauthorized callers cannot probe collection or dependent existence.
    let is_owner = state
        .permissions
        .get_owner("collection", database_id.as_u64(), tenant_id, name)
        .as_deref()
        == Some(&identity.username);

    let is_admin = identity.is_superuser
        || identity.has_role(&crate::control::security::identity::Role::TenantAdmin);

    if !is_owner && !is_admin {
        return Err(err(
            "42501",
            "permission denied: only owner, superuser, or tenant_admin can drop collections",
        ));
    }

    // PURGE requires admin — it bypasses the retention safety net,
    // which an owner alone cannot invoke.
    if purge && !is_admin {
        return Err(err(
            "42501",
            "permission denied: only superuser or tenant_admin may DROP COLLECTION ... PURGE",
        ));
    }

    // Dependent-object check. When CASCADE is NOT specified we refuse
    // the drop if anything points at this collection. The cascade-
    // proposal path (atomic batched Delete* + PurgeCollection) has not
    // landed yet, so CASCADE itself is still rejected — but now with
    // the enumerated dependent list in hand, so the rejection is
    // specific instead of a generic "not yet supported".
    // Implicit SERIAL/BIGSERIAL sequences are dropped in the batch that drops
    // the collection, so they never become orphans. Every other kind can be
    // orphaned by a bare DROP, so those gate the rejection.
    let blocking_dependents = blocking_dependents(state, database_id, tenant_id.as_u64(), name)?;

    if !blocking_dependents.is_empty() && !cascade {
        let deps_list: Vec<String> = blocking_dependents
            .iter()
            .map(|d| format!("{}:{}", d.kind.as_str(), d.name))
            .collect();
        return Err(err(
            "2BP01",
            format!(
                "cannot drop collection '{name}': {} dependent object(s) exist ({}); \
                 drop them individually or retry with CASCADE (batched-cascade propose \
                 not yet implemented — CASCADE currently rejected to avoid orphaned rows)",
                blocking_dependents.len(),
                deps_list.join(", ")
            ),
        ));
    }

    if cascade {
        return Err(err(
            "0A000",
            "DROP COLLECTION ... CASCADE requires atomic batched Delete* + PurgeCollection \
             in one metadata-raft commit — that proposer surface has not landed yet. \
             Drop dependents individually in the meantime.",
        ));
    }
    let _ = cascade_force; // same gate

    // Hard purge irreversibly reclaims Data Plane storage across replicas.
    if purge && crate::control::server::shared::session::ddl_buffer::is_active() {
        return Err(DdlError::from_error(&crate::Error::NotInTransactionBlock {
            statement: "DROP COLLECTION ... PURGE".into(),
        }));
    }

    // Existence + idempotency check. The matrix:
    //
    // | catalog state       | DROP (soft)                 | DROP PURGE             |
    // |---------------------|-----------------------------|------------------------|
    // | active              | proceed                     | proceed (upgrade)      |
    // | soft-deleted        | idempotent OK — already     | proceed (upgrade to    |
    // |                     |   soft-deleted              |   hard-delete)         |
    // | absent (purged/NA)  | 42P01 (or OK if IF EXISTS)  | idempotent OK —        |
    // |                     |                             |   already purged       |
    //
    // The two idempotency branches (already-deleted, already-purged)
    // short-circuit with a success tag and skip the audit pair +
    // propose — re-running a drop that's already a no-op must not
    // spawn extra raft rounds or audit noise. The `if_exists` case
    // joins them on the absent-name branch.
    {
        let catalog = state.credentials.catalog();
        if catalog
            .get_materialized_view(database_id.as_u64(), tenant_id.as_u64(), name)
            .map_err(|error| DdlError::from_error(&error))?
            .is_some()
        {
            return Err(err(
                "2BP01",
                format!(
                    "collection '{name}' is owned by a materialized view; drop the materialized view"
                ),
            ));
        }
        let tree_refs =
            crate::control::server::shared::ddl::neutral::permission_tree::find_active_permission_tree_dependents(
                catalog,
                database_id,
                tenant_id.as_u64(),
                name,
            )
            .map_err(|error| DdlError::from_error(&error))?;
        if !tree_refs.is_empty() {
            return Err(err(
                "2BP01",
                format!(
                    "cannot drop collection '{name}': referenced by active permission tree(s) on \
                     ({}); run ALTER COLLECTION ... DROP PERMISSION_TREE first",
                    tree_refs.join(", ")
                ),
            ));
        }
        match catalog.get_collection(database_id, tenant_id.as_u64(), name) {
            Ok(Some(coll)) if coll.is_active => Ok(Decision::Drop),
            Ok(Some(_)) if purge => Ok(Decision::Drop),
            Ok(Some(_)) => Ok(Decision::AlreadyGone),
            Ok(None) if purge || if_exists => Ok(Decision::AlreadyGone),
            _ => Err(err("42P01", format!("collection '{name}' does not exist"))),
        }
    }
}

/// The delete of each sequence a `SERIAL` / `BIGSERIAL` column of `collection`
/// created. Each replicates, so every node's catalog and sequence registry
/// lose it. A sequence this transaction buffered counts, so a table created
/// and dropped in one transaction drops its implicit sequence too.
fn owned_sequence_deletes(
    catalog: &SystemCatalog,
    database_id: DatabaseId,
    tenant_id: u64,
    collection: &str,
) -> crate::Result<Vec<CatalogEntry>> {
    let committed = catalog.load_sequences_for_tenant(database_id.as_u64(), tenant_id)?;
    let visible = crate::control::catalog_overlay::resolve_tenant_sequences(
        database_id.as_u64(),
        tenant_id,
        committed,
    );
    Ok(
        crate::control::cascade::sequences::owned_by(visible, collection)
            .into_iter()
            .map(|name| CatalogEntry::DeleteSequence {
                database_id: database_id.as_u64(),
                tenant_id,
                name,
                // Frozen by the proposer's stamp.
                target_descriptor_version: 0,
                target_hlc: nodedb_types::Hlc::ZERO,
            })
            .collect(),
    )
}
