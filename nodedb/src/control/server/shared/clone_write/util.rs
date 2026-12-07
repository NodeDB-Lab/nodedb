// SPDX-License-Identifier: BUSL-1.1

//! Small response, metadata, and error-shaping helpers shared by the Document
//! and KV clone write-interception paths.

use std::sync::Arc;

use nodedb_types::{CloneOrigin, CloneStatus, DatabaseId, Lsn, TenantId};

use crate::bridge::envelope::{Response, Status};
use crate::control::security::audit::ArcAuditEmitter;
use crate::control::security::catalog::StoredCollection;
use crate::control::security::identity::{AuthenticatedIdentity, Permission};
use crate::control::server::shared::authorization::authorize_collection;
use crate::control::state::SharedState;
use crate::types::RequestId;

/// Metadata for a cloned collection that still reads from its source.
pub(super) struct ShadowedClone {
    pub coll_name: String,
    pub qualified: String,
    pub desc: StoredCollection,
    pub origin: CloneOrigin,
    pub source_coll_qualified: String,
}

/// Load clone metadata when `relation` targets a `Shadowed` or `Materializing`
/// clone; returns `Ok(None)` for ordinary or already materialized collections.
pub(super) fn load_shadowed_clone(
    state: &SharedState,
    tenant_id: TenantId,
    db_id: DatabaseId,
    relation: &str,
    context: &str,
) -> crate::Result<Option<ShadowedClone>> {
    let coll_name = nodedb_types::CollectionKey::from_relation_name(db_id, relation)?
        .name()
        .to_string();
    let catalog = state.credentials.catalog();
    let desc = catalog
        .get_collection(db_id, tenant_id.as_u64(), &coll_name)
        .map_err(|e| write_err(format!("{context}: get_collection: {e}")))?;
    let Some(desc) = desc else {
        return Ok(None);
    };
    let Some(origin) = desc.cloned_from.clone() else {
        return Ok(None);
    };
    match desc.clone_status {
        CloneStatus::Materialized => return Ok(None),
        CloneStatus::Shadowed | CloneStatus::Materializing { .. } => {}
    }
    let qualified =
        crate::control::planner::sql_plan_convert::convert::db_qualified(db_id, &coll_name);
    let source_coll_qualified = crate::control::planner::sql_plan_convert::convert::db_qualified(
        origin.source_database,
        origin.source_collection.as_str(),
    );
    Ok(Some(ShadowedClone {
        coll_name,
        qualified,
        desc,
        origin,
        source_coll_qualified,
    }))
}

/// Require `Permission::Read` on the source collection of a shadowed clone.
pub(super) fn authorize_source_read(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    origin: &CloneOrigin,
) -> crate::Result<()> {
    let emitter = ArcAuditEmitter(Arc::clone(&state.audit));
    authorize_collection(
        identity,
        origin.source_database,
        &origin.source_collection,
        Permission::Read,
        &state.permissions,
        &state.roles,
        &emitter,
    )?;
    Ok(())
}

/// Human-facing engine name reported by `CloneWriteRequiresMaterialize`.
pub(super) fn clone_engine_name(desc: &StoredCollection) -> String {
    if matches!(desc.primary, nodedb_types::PrimaryEngine::Vector) {
        "vector".to_string()
    } else {
        desc.collection_type.as_str().to_string()
    }
}

/// Build `Error::CloneWriteRequiresMaterialize` (SQLSTATE `55006`) for a
/// shadowed clone write that must materialize first.
pub(super) fn clone_write_requires_materialize(
    state: &SharedState,
    db_id: DatabaseId,
    collection: &str,
    engine: String,
    reason: &'static str,
) -> crate::Result<crate::Error> {
    let database = state
        .credentials
        .catalog()
        .get_database(db_id)
        .map_err(|e| write_err(format!("clone write gate: get_database: {e}")))?
        .map(|d| d.name)
        .unwrap_or_else(|| db_id.to_string());
    Ok(crate::Error::CloneWriteRequiresMaterialize {
        collection: collection.to_string(),
        engine,
        database,
        reason,
    })
}

/// Build a synthetic OK response reporting `affected` rows.
///
/// A copy-on-write clone satisfies a DELETE by recording a tombstone instead of
/// dispatching a row removal, so this is the only place that write's affected
/// count comes from. It has to be a real count: the rows a tombstone hides are
/// rows the statement removed from the clone's view, and a tombstone recorded
/// for a key that was never visible removed nothing.
pub(super) fn synthetic_affected_response(
    request_id: RequestId,
    watermark_lsn: Lsn,
    affected: u64,
) -> Response {
    // Built with the same infallible msgpack primitives the Data Plane's
    // `response_affected` uses, so the count can never go missing here.
    let mut payload = Vec::with_capacity(16);
    nodedb_query::msgpack_scan::write_map_header(&mut payload, 1);
    nodedb_query::msgpack_scan::write_kv_i64(&mut payload, "affected", affected as i64);
    Response {
        request_id,
        status: Status::Ok,
        attempt: 1,
        partial: false,
        payload: payload.into(),
        watermark_lsn,
        error_code: None,
        stage_vote: None,
        read_vshards: crate::types::ReadShards::new(),
        write_set: Vec::new(),
    }
}

/// Build a synthetic OK response for a `RETURNING` write that touched 0 rows.
pub(super) fn synthetic_empty_returning_response(request_id: RequestId) -> Response {
    Response {
        request_id,
        status: Status::Ok,
        attempt: 1,
        partial: false,
        payload: crate::bridge::envelope::Payload::empty(),
        watermark_lsn: Lsn::ZERO,
        error_code: None,
        stage_vote: None,
        read_vshards: crate::types::ReadShards::new(),
        write_set: Vec::new(),
    }
}

/// Wrap a clone write-path failure as a typed dispatch error.
pub(super) fn write_err(msg: impl Into<String>) -> crate::Error {
    crate::Error::Dispatch { detail: msg.into() }
}
