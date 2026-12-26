// SPDX-License-Identifier: BUSL-1.1

//! Handler for `CLONE DATABASE <new> FROM <source> [AS OF SYSTEM TIME <ms> | LATEST]`.
//!
//! Superuser authorization runs before missing-source errors (`42P01`),
//! followed by mirror rejection, `MAX_CLONE_DEPTH` enforcement, duplicate-name
//! check, as-of LSN resolution, descriptor build, catalog propose (whose apply
//! stamps the shadow collections), and `DatabaseCloned` audit run here. The
//! result is the protocol-neutral [`DdlResult`].

use nodedb_sql::ddl_ast::CloneAsOf;
use nodedb_types::{DatabaseId, MAX_CLONE_DEPTH};

use crate::control::catalog_entry::entry::CatalogEntry;
use crate::control::clone::lsn_resolve::{anchored_clone_point, wall_ms_to_lsn};
use crate::control::metadata_proposer::propose_catalog_batch_async_plan;
use crate::control::security::catalog::database_types::{
    DatabaseDescriptor, DatabaseStatus, ParentCloneRef,
};
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::state::SharedState;

use super::super::super::result::{DdlError, DdlResult};
use super::descriptor_propose::{Landed, already_exists, landed, name_held_by_other};
use super::gate::require_superuser;
use super::support::{ddl_err, status};

/// Parameters for `clone_database`, extracted from the parsed AST.
pub struct CloneDatabaseParams<'a> {
    pub new_name: &'a str,
    pub source_name: &'a str,
    pub as_of: &'a CloneAsOf,
}

/// Handle `CLONE DATABASE <new_name> FROM <source_name> [AS OF …]`.
///
/// Required role: `Superuser`.
pub async fn clone_database(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    params: CloneDatabaseParams<'_>,
) -> Result<Vec<DdlResult>, DdlError> {
    let catalog = state.credentials.catalog();

    // ── Resolve optional source id and gate before `42P01` ────────────────────
    let source_db_id = catalog
        .get_database_id_by_name(params.source_name)
        .map_err(|e| DdlError::from_error_in_context("catalog lookup failed", &e))?;

    require_superuser(state, identity, source_db_id, "CLONE DATABASE")?;

    let source_db_id = source_db_id.ok_or_else(|| {
        ddl_err(
            "42P01",
            format!("source database '{}' not found", params.source_name),
        )
    })?;

    let source_descriptor = catalog
        .get_database(source_db_id)
        .map_err(|e| DdlError::from_error_in_context("catalog read failed", &e))?
        .ok_or_else(|| {
            ddl_err(
                "42P01",
                format!(
                    "source database '{}' descriptor missing",
                    params.source_name
                ),
            )
        })?;

    // ── Reject cloning a mirror ───────────────────────────────────────────────
    //
    // Mirror catalog entries don't exist yet in the current implementation.
    // The check below calls a helper that returns `Ok(false)` until the mirror
    // subsystem is wired; when mirrors land, this helper will inspect the
    // descriptor's status.
    if is_mirror_database(&source_descriptor) {
        return Err(DdlError::cannot_clone_mirror(format!(
            "database '{}' is a mirror and cannot be cloned; \
             promote it with ALTER DATABASE {} PROMOTE first",
            params.source_name, params.source_name,
        )));
    }

    // ── Enforce MAX_CLONE_DEPTH ────────────────────────────────────────────────
    let depth = clone_chain_depth(state, source_db_id)
        .map_err(|e| DdlError::from_error_in_context("clone depth check failed", &e))?;

    if depth >= MAX_CLONE_DEPTH {
        return Err(ddl_err(
            nodedb_types::error::sqlstate::CLONE_DEPTH_EXCEEDED,
            format!(
                "clone chain depth {} equals the maximum of {}; \
                 materialize a clone to flatten the chain before cloning again",
                depth, MAX_CLONE_DEPTH,
            ),
        ));
    }

    // ── Reject duplicate name ─────────────────────────────────────────────────
    match catalog.get_database_id_by_name(params.new_name) {
        Ok(Some(_)) => {
            return Err(ddl_err(
                "42P04",
                format!("database '{}' already exists", params.new_name),
            ));
        }
        Ok(None) => {}
        Err(e) => {
            return Err(DdlError::from_error_in_context("catalog lookup failed", &e));
        }
    }

    // ── Resolve as_of LSN ─────────────────────────────────────────────────────
    //
    // For `Latest` we use the current WAL frontier as the clone point.
    //
    // For `SystemTimeMs(t)` the clone point is the highest LSN committed by
    // the end of millisecond `t`, from the WAL's time anchors. A `t` before
    // the oldest retained anchor is refused. So is a `t` before the source
    // database existed: it predates the commit of the WAL state the database
    // was created on.
    //
    // The clone's creation LSN is the WAL frontier, durable and anchored
    // before the clone exists. `Latest` clones at that frontier. A raw
    // frontier counts records no read cut reaches yet. A transaction that
    // reads the clone after its creation then resolves below it and reads
    // the clone as empty.
    let now_ms =
        current_wall_ms().map_err(|e| DdlError::from_error_in_context("clock read failed", &e))?;
    let clone_created_at = anchored_clone_point(state)
        .await
        .map_err(|e| DdlError::from_error_in_context("clone point fsync failed", &e))?;
    let (as_of_lsn, as_of_ms) = match params.as_of {
        CloneAsOf::Latest => (clone_created_at, now_ms),
        CloneAsOf::SystemTimeMs(ms) => {
            let lsn = wall_ms_to_lsn(state, *ms).map_err(|e| {
                ddl_err(
                    "22000",
                    format!("CLONE DATABASE AS OF SYSTEM TIME {ms}: {e}"),
                )
            })?;
            let created = nodedb_types::Lsn::new(source_descriptor.created_at_lsn);
            if let Some(created_ms) = state.ms_to_lsn_inverse(created)
                && *ms < created_ms
            {
                return Err(ddl_err(
                    "22000",
                    format!(
                        "CLONE DATABASE AS OF SYSTEM TIME {ms}: the time predates database \
                         '{}', created on the WAL state committed at {created_ms} ms; \
                         clone it AS OF a later time",
                        params.source_name
                    ),
                ));
            }
            (lsn, *ms)
        }
    };
    crate::fail_point!("database::clone::before_batch");

    // ── Serialized plan + allocate + atomic batch propose ─────────────────────
    //
    // Re-check source identity, mirror status, clone depth, and target name
    // uniqueness under the DDL preparation lock and cluster lease, then
    // allocate target_db_id and commit the CloneDatabase entry.
    let mut deferred_err: Option<DdlError> = None;
    let mut planned_target_id: Option<DatabaseId> = None;
    let batch = propose_catalog_batch_async_plan(state, || async {
        let catalog = state.credentials.catalog();
        let Some(live_source_id) = catalog.get_database_id_by_name(params.source_name)? else {
            deferred_err = Some(ddl_err(
                "42P01",
                format!("source database '{}' not found", params.source_name),
            ));
            return Ok(Vec::new());
        };
        // The clone point and the AS OF checks above read the source before
        // the lock. A database dropped and created again under the source
        // name since then is another database, so those reads do not hold.
        if live_source_id != source_db_id {
            deferred_err = Some(ddl_err(
                "40001",
                format!(
                    "transient: source database '{}' was dropped and created again during \
                     CLONE DATABASE, retry",
                    params.source_name
                ),
            ));
            return Ok(Vec::new());
        }
        let Some(live_source_desc) = catalog.get_database(live_source_id)? else {
            deferred_err = Some(ddl_err(
                "42P01",
                format!(
                    "source database '{}' descriptor missing",
                    params.source_name
                ),
            ));
            return Ok(Vec::new());
        };
        if is_mirror_database(&live_source_desc) {
            deferred_err = Some(DdlError::cannot_clone_mirror(format!(
                "database '{}' is a mirror and cannot be cloned; \
                 promote it with ALTER DATABASE {} PROMOTE first",
                params.source_name, params.source_name,
            )));
            return Ok(Vec::new());
        }
        let live_depth = clone_chain_depth(state, live_source_id)?;
        if live_depth >= MAX_CLONE_DEPTH {
            deferred_err = Some(ddl_err(
                nodedb_types::error::sqlstate::CLONE_DEPTH_EXCEEDED,
                format!(
                    "clone chain depth {} equals the maximum of {}; \
                     materialize a clone to flatten the chain before cloning again",
                    live_depth, MAX_CLONE_DEPTH,
                ),
            ));
            return Ok(Vec::new());
        }
        if name_held_by_other(catalog, params.new_name, None)? {
            deferred_err = Some(already_exists(params.new_name));
            return Ok(Vec::new());
        }

        let target_db_id = crate::control::database::allocate_database_id(state).await?;
        let target_descriptor = DatabaseDescriptor {
            id: target_db_id,
            name: params.new_name.to_string(),
            status: DatabaseStatus::Cloning,
            created_at_lsn: clone_created_at.as_u64(),
            quota_ref: live_source_desc.quota_ref,
            parent_clone: Some(ParentCloneRef {
                source_db_id: live_source_id,
                as_of_lsn: as_of_lsn.as_u64(),
                as_of_ms: as_of_ms as u64,
                kv_surrogate_ceiling: Some(state.surrogate_assigner.current_hwm()),
            }),
            mirror_origin: None,
            audit_dml: nodedb_types::AuditDmlMode::None,
            idle_session_timeout_secs: 0,
        };

        // The proposer stamps the incarnation the shadow collections take. The
        // apply writes the descriptor, stamps a shadow descriptor and an owner
        // row for every active source collection, copies the source's
        // database-scoped catalog rows (synonym groups and custom types
        // included), and writes the lineage edge last.
        planned_target_id = Some(target_db_id);
        Ok(vec![CatalogEntry::CloneDatabase {
            target_descriptor: Box::new(target_descriptor),
            source_db_id: live_source_id.as_u64(),
            incarnation: nodedb_types::Hlc::ZERO,
        }])
    })
    .await
    .map_err(|e| DdlError::from_error_in_context("catalog propose failed", &e))?;

    if let Some(err) = deferred_err {
        return Err(err);
    }
    let Some(target_db_id) = planned_target_id else {
        return Err(DdlError::internal(
            "CLONE DATABASE planned no catalog entry without an error",
        ));
    };

    // The applier refuses a name another database holds. A replicated entry
    // that did not land lost the name to a racing create or clone.
    if landed(
        state.credentials.catalog(),
        batch.outcome,
        target_db_id,
        params.new_name,
    )? == Landed::NameTaken
    {
        return Err(already_exists(params.new_name));
    }

    state.audit_record_with_db(
        crate::control::security::audit::AuditEvent::DatabaseCloned,
        None,
        Some(target_db_id),
        &identity.username,
        &format!(
            "CLONE DATABASE {} FROM {} AS OF SYSTEM TIME {}",
            params.new_name, params.source_name, as_of_ms
        ),
    );

    Ok(status("CLONE DATABASE"))
}

// ── helpers ───────────────────────────────────────────────────────────────────

/// Returns `true` if `descriptor` represents a mirror database.
///
/// Mirror catalog entries do not exist in the current implementation;
/// this helper will be updated to inspect `DatabaseStatus::Mirroring`
/// when the mirror subsystem is wired.  Until then it returns `false`
/// so all non-mirror paths proceed normally.
fn is_mirror_database(descriptor: &DatabaseDescriptor) -> bool {
    matches!(descriptor.status, DatabaseStatus::Mirroring)
}

/// Walk the `parent_clone` chain upward from `start_db_id`, counting hops.
/// Returns the depth (0 = no clone ancestry, 1 = direct clone, …).
///
/// The chain is bounded by `MAX_CLONE_DEPTH` — if we count more hops than
/// that we short-circuit and return `MAX_CLONE_DEPTH + 1` so the caller's
/// `>= MAX_CLONE_DEPTH` guard fires.
fn clone_chain_depth(state: &SharedState, start_db_id: DatabaseId) -> crate::Result<u32> {
    let catalog = state.credentials.catalog();

    let mut current = start_db_id;
    let mut depth: u32 = 0;

    loop {
        if depth > MAX_CLONE_DEPTH {
            return Ok(depth);
        }
        let desc = catalog.get_database(current)?;
        match desc.and_then(|d| d.parent_clone) {
            None => return Ok(depth),
            Some(parent) => {
                current = parent.source_db_id;
                depth += 1;
            }
        }
    }
}

/// Current wall-clock milliseconds since Unix epoch.
///
/// Returns `Err` if the system clock is set before the Unix epoch — caller
/// must surface the failure rather than silently substituting a sentinel.
fn current_wall_ms() -> crate::Result<i64> {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .map_err(|e| crate::Error::Internal {
            detail: format!("clone_database: system clock predates Unix epoch: {e}"),
        })
}

#[cfg(test)]
#[path = "clone_tests.rs"]
mod tests;
