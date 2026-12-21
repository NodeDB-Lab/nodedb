use super::*;
use crate::bridge::envelope::PhysicalPlan;
use crate::control::security::identity::{AuthMethod, DatabaseSet};
use crate::types::VShardId;
use nodedb_physical::physical_plan::KvOp;

fn identity(roles: Vec<Role>, databases: DatabaseSet) -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_regular(
        7,
        "reader",
        TenantId::new(9),
        AuthMethod::Trust,
        roles,
        None,
        databases,
    )
}

fn read_task() -> PhysicalTask {
    PhysicalTask {
        tenant_id: TenantId::new(9),
        database_id: DatabaseId::DEFAULT,
        vshard_id: VShardId::new(0),
        plan: PhysicalPlan::Kv(KvOp::Get {
            collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, "orders"),
            key: Vec::new(),
            rls_filters: Vec::new(),
            surrogate_ceiling: None,
            system_time: nodedb_types::SystemTimeScope::Current,
        }),
        post_set_op: nodedb_physical::physical_task::PostSetOp::None,
        txn_id: None,
    }
}

#[test]
fn database_scope_denial_is_typed() {
    let id = identity(
        Vec::new(),
        DatabaseSet::Some(smallvec::smallvec![DatabaseId::DEFAULT]),
    );
    let error = authorize_database(&id, DatabaseId::new(2), &NoopAuditEmitter)
        .expect_err("database outside identity scope must be denied");
    assert!(error.resource().contains("database"));
}

#[test]
fn explicit_collection_grant_is_accepted() {
    let permissions = PermissionStore::new();
    let roles = RoleStore::new();
    permissions
        .grant(
            "collection:0:9:orders",
            "user:reader",
            Permission::Read,
            "admin",
            None,
        )
        .expect("in-memory grant must succeed");
    let id = identity(
        Vec::new(),
        DatabaseSet::Some(smallvec::smallvec![DatabaseId::DEFAULT]),
    );

    assert!(
        authorize_task_set(&id, &[read_task()], &permissions, &roles, &NoopAuditEmitter,).is_ok()
    );
}

#[test]
fn task_set_fails_closed_when_a_resource_is_missing_permission() {
    let id = identity(
        Vec::new(),
        DatabaseSet::Some(smallvec::smallvec![DatabaseId::DEFAULT]),
    );
    assert!(
        authorize_task_set(
            &id,
            &[read_task()],
            &PermissionStore::new(),
            &RoleStore::new(),
            &NoopAuditEmitter,
        )
        .is_err()
    );
}

#[test]
fn system_collection_and_wrong_database_role_are_denied() {
    let permissions = PermissionStore::new();
    let roles = RoleStore::new();
    let id = identity(
        vec![Role::DatabaseReader(DatabaseId::new(3))],
        DatabaseSet::Some(smallvec::smallvec![DatabaseId::new(3), DatabaseId::new(4)]),
    );
    assert!(
        authorize_collection_requirement(
            &id,
            DatabaseId::new(3),
            "_SyStEm.audit_log",
            Permission::Read,
            &permissions,
            &roles,
            &NoopAuditEmitter,
        )
        .is_err()
    );
    assert!(
        authorize_collection_requirement(
            &id,
            DatabaseId::new(4),
            "orders",
            Permission::Read,
            &permissions,
            &roles,
            &NoopAuditEmitter,
        )
        .is_err()
    );
}

fn truncate_task(erase_history: bool) -> PhysicalTask {
    PhysicalTask {
        plan: PhysicalPlan::Columnar(nodedb_physical::physical_plan::ColumnarOp::Truncate {
            collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, "orders"),
            restart_identity: false,
            system_from: None,
            erase_history,
            provenance: None,
        }),
        ..read_task()
    }
}

/// A write grant covers a truncate that keeps history. A truncate that
/// erases history requires `Admin`, so the same grant is refused. Only
/// the sync truncate plans the erasing shape.
#[test]
fn erasing_history_on_truncate_requires_admin_beyond_a_write_grant() {
    let permissions = PermissionStore::new();
    let roles = RoleStore::new();
    permissions
        .grant(
            "collection:0:9:orders",
            "user:reader",
            Permission::Write,
            "admin",
            None,
        )
        .expect("in-memory grant must succeed");
    let id = identity(
        Vec::new(),
        DatabaseSet::Some(smallvec::smallvec![DatabaseId::DEFAULT]),
    );

    assert!(
        authorize_task_set(
            &id,
            &[truncate_task(false)],
            &permissions,
            &roles,
            &NoopAuditEmitter,
        )
        .is_ok(),
        "a write grant authorizes a truncate that keeps history"
    );
    let refused = authorize_task_set(
        &id,
        &[truncate_task(true)],
        &permissions,
        &roles,
        &NoopAuditEmitter,
    );
    assert!(
        refused.is_err(),
        "a write grant must not authorize a truncate that erases history"
    );
}

#[test]
fn authorize_tenant_permission_scopes_database_roles_to_their_database() {
    let permissions = PermissionStore::new();
    let roles = RoleStore::new();
    let db2 = DatabaseId::new(2);
    let db3 = DatabaseId::new(3);
    let owner = identity(
        vec![Role::DatabaseOwner(db2)],
        DatabaseSet::Some(smallvec::smallvec![db2, db3]),
    );

    assert!(
        authorize_tenant_permission(
            &owner,
            TenantId::new(9),
            db2,
            Permission::Read,
            &permissions,
            &roles,
            &NoopAuditEmitter,
        )
        .is_ok()
    );
    assert!(
        authorize_tenant_permission(
            &owner,
            TenantId::new(9),
            db3,
            Permission::Read,
            &permissions,
            &roles,
            &NoopAuditEmitter,
        )
        .is_err()
    );
}
