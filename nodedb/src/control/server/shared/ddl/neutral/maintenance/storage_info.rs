// SPDX-License-Identifier: BUSL-1.1

//! `SHOW STORAGE FOR collection` and `SHOW COMPACTION STATUS` handlers.
//!
//! Both result sets are all-text columns, so the protocol-neutral
//! [`ShapedRows`] carries `DdlColType::Text` per column and each cell as its
//! `String` form.

use std::sync::Arc;

use nodedb_types::DatabaseId;

use crate::control::server::response_shape::types::ColumnSpec;
use crate::control::server::response_shape::types::DdlColType;
use serde_json::{Map, Value as JsonValue};

use crate::control::security::audit::{ArcAuditEmitter, NoopAuditEmitter};
use crate::control::security::identity::{AuthenticatedIdentity, Permission};
use crate::control::server::response_shape::types::ShapedRows;
use crate::control::server::shared::authorization::authorize_collection;
use crate::control::server::shared::ddl::sql_parse::parse_ident_token;
use crate::control::state::SharedState;

use super::super::super::result::{DdlError, DdlResult};
use super::support::ddl_err;

/// Columns of `handle_show_storage`.
pub(crate) const SHOW_STORAGE_COLUMNS: &[ColumnSpec] = &[
    ColumnSpec::new("collection", DdlColType::Text),
    ColumnSpec::new("columns", DdlColType::Text),
    ColumnSpec::new("row_count", DdlColType::Text),
    ColumnSpec::new("last_analyzed", DdlColType::Text),
];

/// Handle `SHOW STORAGE FOR collection`.
pub fn handle_show_storage(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    parts: &[&str],
    database_id: DatabaseId,
) -> Result<Vec<DdlResult>, DdlError> {
    // SHOW STORAGE FOR collection
    let collection = parse_ident_token(
        parts
            .get(3)
            .ok_or_else(|| ddl_err("42601", "syntax: SHOW STORAGE FOR <collection>"))?,
    )?;
    authorize_storage_read(state, identity, database_id, &collection)?;

    let tenant_id = identity.tenant_id.as_u64();

    // Verify collection exists.
    if state
        .credentials
        .catalog()
        .get_collection(database_id, tenant_id, &collection)
        .ok()
        .flatten()
        .is_none()
    {
        return Err(ddl_err(
            "42P01",
            format!("collection \"{collection}\" does not exist"),
        ));
    }

    // Load column stats if available (from last ANALYZE).
    let stats = state
        .credentials
        .catalog()
        .load_column_stats(database_id.as_u64(), tenant_id, &collection)
        .ok()
        .unwrap_or_default();

    let columns = ColumnSpec::names(SHOW_STORAGE_COLUMNS);

    let row_count = stats.first().map_or(0, |s| s.row_count);
    let last_analyzed = stats
        .first()
        .map(|s| {
            if s.analyzed_at > 0 {
                format!("{}ms ago", now_ms().saturating_sub(s.analyzed_at))
            } else {
                "never".to_string()
            }
        })
        .unwrap_or_else(|| "never".to_string());

    let mut row = Map::new();
    row.insert(
        "collection".to_string(),
        JsonValue::String(collection.clone()),
    );
    row.insert(
        "columns".to_string(),
        JsonValue::String(stats.len().to_string()),
    );
    row.insert(
        "row_count".to_string(),
        JsonValue::String(row_count.to_string()),
    );
    row.insert(
        "last_analyzed".to_string(),
        JsonValue::String(last_analyzed),
    );

    Ok(vec![DdlResult::Rows(ShapedRows::text_rows(
        columns,
        vec![row],
    ))])
}

/// Columns of `handle_show_compaction_status`.
pub(crate) const SHOW_COMPACTION_STATUS_COLUMNS: &[ColumnSpec] = &[
    ColumnSpec::new("status", DdlColType::Text),
    ColumnSpec::new("pending_jobs", DdlColType::Text),
    ColumnSpec::new("compaction_debt", DdlColType::Text),
];

/// Handle `SHOW COMPACTION STATUS`.
pub fn handle_show_compaction_status(
    _state: &SharedState,
    _identity: &AuthenticatedIdentity,
) -> Result<Vec<DdlResult>, DdlError> {
    let columns = ColumnSpec::names(SHOW_COMPACTION_STATUS_COLUMNS);

    // Compaction runs automatically in the Data Plane. We report the current
    // state as "idle" — detailed stats require Data Plane query support.
    let mut row = Map::new();
    row.insert("status".to_string(), JsonValue::String("idle".to_string()));
    row.insert(
        "pending_jobs".to_string(),
        JsonValue::String("0".to_string()),
    );
    row.insert(
        "compaction_debt".to_string(),
        JsonValue::String("0".to_string()),
    );

    Ok(vec![DdlResult::Rows(ShapedRows::text_rows(
        columns,
        vec![row],
    ))])
}

/// Require `Permission::Read` or `Permission::Monitor` on `collection` before
/// revealing collection existence or reading storage metadata.
fn authorize_storage_read(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    collection: &str,
) -> Result<(), DdlError> {
    if authorize_collection(
        identity,
        database_id,
        collection,
        Permission::Read,
        &state.permissions,
        &state.roles,
        &NoopAuditEmitter,
    )
    .is_ok()
    {
        return Ok(());
    }
    let audit = ArcAuditEmitter(Arc::clone(&state.audit));
    authorize_collection(
        identity,
        database_id,
        collection,
        Permission::Monitor,
        &state.permissions,
        &state.roles,
        &audit,
    )
    .map_err(|error| ddl_err("42501", format!("permission denied: {}", error.resource())))
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bridge::dispatch::Dispatcher;
    use crate::control::security::catalog::StoredCollection;
    use crate::control::security::identity::{AuthMethod, DatabaseSet, Role};
    use crate::control::security::permission::collection_target;
    use crate::types::TenantId;
    use crate::wal::WalManager;

    fn test_state() -> (tempfile::TempDir, Arc<SharedState>) {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = Arc::new(
            WalManager::open_for_testing(&dir.path().join("storage-info.wal")).expect("wal"),
        );
        let (dispatcher, _sides) = Dispatcher::new(1, 16);
        let state = SharedState::new(dispatcher, wal).expect("state");
        (dir, state)
    }

    fn user(id: u64, name: &str, roles: Vec<Role>, dbs: DatabaseSet) -> AuthenticatedIdentity {
        AuthenticatedIdentity::new_regular(
            id,
            name,
            TenantId::new(1),
            AuthMethod::Trust,
            roles,
            None,
            dbs,
        )
    }

    #[test]
    fn show_storage_requires_read_or_monitor_before_existence_check() {
        let (_dir, state) = test_state();
        let db = DatabaseId::DEFAULT;
        let other_db = DatabaseId::new(2);
        let tenant = TenantId::new(1);

        let coll = StoredCollection::stamped_for_test(tenant.as_u64(), "events", "alice");
        state
            .credentials
            .catalog()
            .put_collection(db, &coll)
            .expect("seed collection");
        state
            .permissions
            .set_owner("collection", db.as_u64(), tenant, "events", "alice", None)
            .expect("set owner");

        let db_set = DatabaseSet::Some(smallvec::smallvec![db]);
        let stranger = user(
            10,
            "eve",
            vec![Role::Custom("nobody".into())],
            db_set.clone(),
        );
        let ca = user(11, "ca", vec![Role::ClusterAdmin], db_set.clone());
        let wrong_db = user(
            12,
            "dbo_other",
            vec![Role::DatabaseReader(other_db)],
            db_set.clone(),
        );
        let monitor = user(13, "mon", vec![Role::Monitor], db_set.clone());
        let reader = user(14, "ro", vec![Role::ReadOnly], db_set.clone());
        let owner = user(15, "alice", vec![], db_set.clone());
        let ta = user(16, "ta", vec![Role::TenantAdmin], db_set);
        let monitor_no_db = user(
            17,
            "mon_nodb",
            vec![Role::Monitor],
            DatabaseSet::Some(smallvec::smallvec![other_db]),
        );

        // Unauthorized callers get identical 42501 on existing and missing collections.
        for caller in [&stranger, &ca, &wrong_db, &monitor_no_db] {
            for target in ["events", "nonexistent"] {
                let parts = ["SHOW", "STORAGE", "FOR", target];
                let err = handle_show_storage(&state, caller, &parts, db)
                    .expect_err("unauthorized caller must be refused");
                assert_eq!(err.sqlstate, "42501");
            }
        }

        // Monitor must still be denied on _system collections.
        for sys_target in ["_system_audit", "\"_system.users\""] {
            let sys_err = handle_show_storage(
                &state,
                &monitor,
                &["SHOW", "STORAGE", "FOR", sys_target],
                db,
            )
            .expect_err("monitor cannot inspect _system collection");
            assert_eq!(sys_err.sqlstate, "42501", "target={sys_target}");
        }

        // Monitor, ReadOnly, owner, TenantAdmin, and explicit Read/Monitor grantees succeed.
        for (role_label, caller) in [
            ("monitor", &monitor),
            ("readonly", &reader),
            ("owner", &owner),
            ("tenant_admin", &ta),
        ] {
            assert!(
                handle_show_storage(&state, caller, &["SHOW", "STORAGE", "FOR", "events"], db)
                    .is_ok(),
                "{role_label} must be allowed to SHOW STORAGE"
            );
        }

        state
            .permissions
            .grant(
                &collection_target(db, tenant, "events"),
                "user:eve",
                Permission::Monitor,
                "alice",
                None,
            )
            .expect("grant monitor");
        assert!(
            handle_show_storage(&state, &stranger, &["SHOW", "STORAGE", "FOR", "events"], db)
                .is_ok()
        );
    }
}
