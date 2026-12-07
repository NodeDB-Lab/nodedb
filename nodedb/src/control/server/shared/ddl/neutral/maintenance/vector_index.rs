// SPDX-License-Identifier: BUSL-1.1

//! Vector index lifecycle DDL handlers.
//!
//! - `SHOW VECTOR INDEX status ON collection.column` — query live stats from Data Plane
//! - `ALTER VECTOR INDEX ON collection.column SEAL` — force-seal growing segment
//! - `ALTER VECTOR INDEX ON collection.column COMPACT` — tombstone compaction
//!
//! `ALTER VECTOR INDEX ... SET (...)` lives in [`super::vector_index_set`].
//!
//! The `SHOW` result set is all-text columns, so the protocol-neutral
//! [`ShapedRows`] carries `DdlColType::Text` per column and each cell as its
//! `String` form. The Data Plane dispatch paths (`dispatch_to_data_plane`,
//! plan construction, ordering) run here.

use crate::control::server::response_shape::types::ColumnSpec;
use crate::control::server::response_shape::types::DdlColType;
use serde_json::{Map, Value as JsonValue};

use crate::bridge::envelope::PhysicalPlan;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::response_shape::types::ShapedRows;
use crate::control::state::SharedState;
use crate::types::DatabaseId;
use crate::types::TraceId;
use nodedb_physical::physical_plan::VectorOp;

use super::super::super::result::{DdlError, DdlResult};
use super::collection_column::parse_collection_column;
use super::support::ddl_err;

/// Columns of `handle_show_vector_index`.
pub(crate) const SHOW_VECTOR_INDEX_COLUMNS: &[ColumnSpec] = &[
    ColumnSpec::new("property", DdlColType::Text),
    ColumnSpec::new("value", DdlColType::Text),
];

/// Handle `SHOW VECTOR INDEX status ON collection.column`.
///
/// Dispatches `VectorOp::QueryStats` to the Data Plane, awaits the response,
/// and formats the `VectorIndexStats` payload as a result set.
pub async fn handle_show_vector_index(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    sql: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    // Parse: SHOW VECTOR INDEX status ON <collection>.<column>
    // or:   SHOW VECTOR INDEX status ON <collection>
    let (collection, field_name) = parse_collection_column(sql, " ON ")?;
    authorize_vector_index_read(state, identity, database_id, &collection)?;
    let tenant_id = identity.tenant_id;
    let vshard = nodedb_types::CollectionKey::from_bare(database_id, &collection).vshard();

    let plan = PhysicalPlan::Vector(VectorOp::QueryStats {
        collection: nodedb_types::QualifiedCollection::new(database_id, &collection),
        field_name: field_name.clone(),
    });

    let resp = crate::control::server::dispatch_utils::dispatch_to_data_plane(
        state,
        tenant_id,
        database_id,
        vshard,
        plan,
        TraceId::ZERO,
    )
    .await
    .map_err(|e| DdlError::from_error(&e))?;

    if resp.payload.is_empty() {
        return Err(ddl_err(
            "42P01",
            format!("no vector index found for \"{collection}.{field_name}\""),
        ));
    }

    let stats: nodedb_types::VectorIndexStats = zerompk::from_msgpack(&resp.payload)
        .map_err(|e| DdlError::internal(format!("decode vector stats: {e}")))?;

    let columns = ColumnSpec::names(SHOW_VECTOR_INDEX_COLUMNS);

    let mut pairs: Vec<(&str, String)> = vec![
        ("dimensions", stats.dimensions.to_string()),
        ("metric", stats.metric.clone()),
        ("index_type", stats.index_type.to_string()),
        ("sealed_segments", stats.sealed_count.to_string()),
        ("building_segments", stats.building_count.to_string()),
        ("growing_vectors", stats.growing_vectors.to_string()),
        ("sealed_vectors", stats.sealed_vectors.to_string()),
        ("live_count", stats.live_count.to_string()),
        ("tombstone_count", stats.tombstone_count.to_string()),
        ("tombstone_ratio", format!("{:.4}", stats.tombstone_ratio)),
        ("quantization", stats.quantization.to_string()),
        (
            "memory_mb",
            format!("{:.1}", stats.memory_bytes as f64 / (1024.0 * 1024.0)),
        ),
        (
            "disk_mb",
            format!("{:.1}", stats.disk_bytes as f64 / (1024.0 * 1024.0)),
        ),
        ("build_in_progress", stats.build_in_progress.to_string()),
        ("builds_queued", stats.builds_queued.to_string()),
        ("builds_completed", stats.builds_completed.to_string()),
        ("builds_failed", stats.builds_failed.to_string()),
        ("hnsw_m", stats.hnsw_m.to_string()),
        ("hnsw_m0", stats.hnsw_m0.to_string()),
        (
            "hnsw_ef_construction",
            stats.hnsw_ef_construction.to_string(),
        ),
        ("seal_threshold", stats.seal_threshold.to_string()),
        ("mmap_segments", stats.mmap_segment_count.to_string()),
    ];
    if let Some(ivf) = &stats.ivf {
        pairs.extend([
            ("ivf_training_threshold", ivf.training_threshold.to_string()),
            ("ivf_trained", ivf.trained.to_string()),
            ("ivf_trained_on", ivf.trained_on.to_string()),
            ("ivf_trained_at_ms", ivf.trained_at_ms.to_string()),
            ("ivf_indexed_vectors", ivf.indexed_vectors.to_string()),
            ("ivf_cells", ivf.cells.to_string()),
            ("ivf_nprobe", ivf.nprobe.to_string()),
        ]);
    }

    let rows: Vec<Map<String, JsonValue>> = pairs
        .into_iter()
        .map(|(prop, val)| {
            let mut row = Map::new();
            row.insert("property".to_string(), JsonValue::String(prop.to_string()));
            row.insert("value".to_string(), JsonValue::String(val));
            row
        })
        .collect();

    Ok(vec![DdlResult::Rows(ShapedRows::text_rows(columns, rows))])
}

/// Handle `ALTER VECTOR INDEX ON collection.column SEAL`.
pub async fn handle_alter_vector_index_seal(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    sql: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    let (collection, field_name) = parse_collection_column(sql, " ON ")?;
    crate::control::server::shared::ddl::neutral::object_permission::require_owner_or_admin(
        state,
        identity,
        database_id,
        &collection,
        "seal a vector index",
    )?;
    let tenant_id = identity.tenant_id;
    let vshard = nodedb_types::CollectionKey::from_bare(database_id, &collection).vshard();

    let plan = PhysicalPlan::Vector(VectorOp::Seal {
        collection: nodedb_types::QualifiedCollection::new(database_id, &collection),
        field_name,
    });

    crate::control::server::dispatch_utils::dispatch_to_data_plane(
        state,
        tenant_id,
        database_id,
        vshard,
        plan,
        TraceId::ZERO,
    )
    .await
    .map_err(|e| DdlError::from_error(&e))?;

    Ok(vec![DdlResult::Status {
        command: "SEAL".to_string(),
        rows_affected: None,
    }])
}

/// Handle `ALTER VECTOR INDEX ON collection.column COMPACT`.
pub async fn handle_alter_vector_index_compact(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    sql: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    let (collection, field_name) = parse_collection_column(sql, " ON ")?;
    crate::control::server::shared::ddl::neutral::object_permission::require_owner_or_admin(
        state,
        identity,
        database_id,
        &collection,
        "compact a vector index",
    )?;
    let tenant_id = identity.tenant_id;
    let vshard = nodedb_types::CollectionKey::from_bare(database_id, &collection).vshard();

    let plan = PhysicalPlan::Vector(VectorOp::CompactIndex {
        collection: nodedb_types::QualifiedCollection::new(database_id, &collection),
        field_name,
    });

    crate::control::server::dispatch_utils::dispatch_to_data_plane(
        state,
        tenant_id,
        database_id,
        vshard,
        plan,
        TraceId::ZERO,
    )
    .await
    .map_err(|e| DdlError::from_error(&e))?;

    Ok(vec![DdlResult::Status {
        command: "COMPACT".to_string(),
        rows_affected: None,
    }])
}

/// Require `Permission::Read` on `collection` before exposing vector index stats.
fn authorize_vector_index_read(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    collection: &str,
) -> Result<(), DdlError> {
    let audit =
        crate::control::security::audit::ArcAuditEmitter(std::sync::Arc::clone(&state.audit));
    crate::control::server::shared::authorization::authorize_collection(
        identity,
        database_id,
        collection,
        crate::control::security::identity::Permission::Read,
        &state.permissions,
        &state.roles,
        &audit,
    )
    .map_err(|error| ddl_err("42501", format!("permission denied: {}", error.resource())))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::bridge::dispatch::Dispatcher;
    use crate::control::security::identity::{AuthMethod, DatabaseSet, Permission, Role};
    use crate::control::security::permission::collection_target;
    use crate::types::TenantId;
    use crate::wal::WalManager;

    fn test_state() -> (tempfile::TempDir, Arc<SharedState>) {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = Arc::new(
            WalManager::open_for_testing(&dir.path().join("vector-idx-authz.wal")).expect("wal"),
        );
        let (dispatcher, _sides) = Dispatcher::new(1, 64);
        let state = SharedState::new(dispatcher, wal).expect("state");
        (dir, state)
    }

    #[test]
    fn show_vector_index_requires_collection_read_permission() {
        let (_dir, state) = test_state();
        let tenant = TenantId::new(1);
        let stranger = AuthenticatedIdentity::new_regular(
            10,
            "stranger",
            tenant,
            AuthMethod::Trust,
            vec![Role::Custom("nobody".into())],
            None,
            DatabaseSet::Some(smallvec::smallvec![DatabaseId::DEFAULT]),
        );

        let err = authorize_vector_index_read(&state, &stranger, DatabaseId::DEFAULT, "vecs")
            .expect_err("ungranted caller must be refused");
        assert_eq!(err.sqlstate, "42501");

        state
            .permissions
            .grant(
                &collection_target(DatabaseId::DEFAULT, tenant, "vecs"),
                "user:stranger",
                Permission::Read,
                "admin",
                None,
            )
            .expect("grant select");
        assert!(
            authorize_vector_index_read(&state, &stranger, DatabaseId::DEFAULT, "vecs").is_ok()
        );

        let reader = AuthenticatedIdentity::new_regular(
            11,
            "reader",
            tenant,
            AuthMethod::Trust,
            vec![Role::ReadOnly],
            None,
            DatabaseSet::Some(smallvec::smallvec![DatabaseId::DEFAULT]),
        );
        assert!(authorize_vector_index_read(&state, &reader, DatabaseId::DEFAULT, "vecs").is_ok());
    }
}
