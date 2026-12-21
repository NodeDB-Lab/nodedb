use super::{IlpPreflightFailure, preflight_ilp_batch};

use crate::control::security::audit::emitter::test_helpers::CapturingEmitter;
use crate::control::security::audit::{
    AuditEmitContext, AuditEmitter, AuditEvent, NoopAuditEmitter,
};
use crate::control::security::identity::{
    AuthMethod, AuthenticatedIdentity, DatabaseSet, Permission,
};
use crate::control::security::permission::PermissionStore;
use crate::control::security::role::RoleStore;
use crate::types::{DatabaseId, TenantId};
use std::sync::Mutex;

#[derive(Clone, Debug)]
struct CapturedAuditEvent {
    event: AuditEvent,
    source: String,
    auth_user_id: String,
    auth_user_name: String,
    tenant_id: Option<TenantId>,
}

struct ContextCapturingEmitter {
    events: Mutex<Vec<CapturedAuditEvent>>,
}

impl ContextCapturingEmitter {
    fn new() -> Self {
        Self {
            events: Mutex::new(Vec::new()),
        }
    }

    fn recorded(&self) -> Vec<CapturedAuditEvent> {
        self.events
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }
}

impl AuditEmitter for ContextCapturingEmitter {
    fn emit(&self, event: AuditEvent, source: &str, _detail: &str, context: AuditEmitContext<'_>) {
        let mut events = self
            .events
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        events.push(CapturedAuditEvent {
            event,
            source: source.into(),
            auth_user_id: context.auth_user_id.into(),
            auth_user_name: context.auth_user_name.into(),
            tenant_id: context.tenant_id,
        });
    }
}

fn identity(database_id: DatabaseId) -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_regular(
        7,
        "ingester",
        TenantId::new(9),
        AuthMethod::ApiKey,
        Vec::new(),
        Some(database_id),
        DatabaseSet::Some(smallvec::smallvec![database_id]),
    )
}

fn grant_write(permissions: &PermissionStore, collection: &str) {
    let target = format!("collection:7:9:{collection}");
    permissions
        .grant(&target, "user:ingester", Permission::Write, "admin", None)
        .expect("in-memory grant succeeds");
}

fn preflight(
    batch: &str,
    permissions: &PermissionStore,
) -> Result<Vec<super::IlpMeasurementBatch>, IlpPreflightFailure> {
    preflight_ilp_batch(
        &identity(DatabaseId::new(7)),
        DatabaseId::new(7),
        batch,
        permissions,
        &RoleStore::new(),
        &NoopAuditEmitter,
    )
}

#[test]
fn groups_two_measurements_in_canonical_order_and_preserves_source_order() {
    let permissions = PermissionStore::new();
    grant_write(&permissions, "cpu");
    grant_write(&permissions, "mem");

    let groups = preflight("mem value=1i\ncpu value=2i\nmem value=3i\n", &permissions)
        .expect("all measurements are writable");

    assert_eq!(groups.len(), 2);
    assert_eq!(groups[0].measurement, "cpu");
    assert_eq!(groups[0].raw_lines, vec!["cpu value=2i"]);
    assert_eq!(groups[1].measurement, "mem");
    assert_eq!(groups[1].raw_lines, vec!["mem value=1i", "mem value=3i"]);
}

/// The line timestamp is projected apart from the tag and field columns.
/// A tag or field that happens to be called `timestamp` stays a field.
#[test]
fn projection_holds_the_inferred_time_column_apart_from_fields() {
    let permissions = PermissionStore::new();
    grant_write(&permissions, "cpu");

    let groups = preflight("cpu,host=a value=1i,timestamp=2i 1000\n", &permissions)
        .expect("the measurement is writable");

    assert_eq!(
        groups[0].catalog_time_column,
        Some(("timestamp".to_owned(), "TIMESTAMP".to_owned()))
    );
    assert_eq!(
        groups[0].catalog_fields,
        vec![
            ("host".to_owned(), "SYMBOL".to_owned()),
            ("value".to_owned(), "BIGINT".to_owned()),
            ("timestamp".to_owned(), "BIGINT".to_owned()),
        ]
    );
}

#[test]
fn comments_blanks_and_escaped_measurements_use_canonical_grouping() {
    let permissions = PermissionStore::new();
    grant_write(&permissions, "cpu load");

    let groups = preflight(
        "# comment\n\n cpu\\ load value=1i\ncpu\\ load value=2i\n",
        &permissions,
    )
    .expect("escaped measurement is writable");

    assert_eq!(groups.len(), 1);
    assert_eq!(groups[0].measurement, "cpu load");
    assert_eq!(
        groups[0].raw_lines,
        vec![" cpu\\ load value=1i", "cpu\\ load value=2i"]
    );
}

#[test]
fn empty_or_comment_only_batch_is_rejected_before_quota_or_dispatch() {
    let permissions = PermissionStore::new();

    assert_eq!(
        preflight(" \n# comment\n", &permissions),
        Err(IlpPreflightFailure::Parse)
    );
}

#[test]
fn malformed_batch_fails_before_any_measurement_can_be_authorized_or_dispatched() {
    let permissions = PermissionStore::new();
    grant_write(&permissions, "cpu");

    assert_eq!(
        preflight(
            "cpu value=1i\nthis is not valid ILP trailing\n",
            &permissions
        ),
        Err(IlpPreflightFailure::Parse)
    );
}

#[test]
fn second_ungranted_collection_rejects_before_authorized_work_can_run() {
    let permissions = PermissionStore::new();
    grant_write(&permissions, "cpu");
    let mut authorized_work_runs = 0;

    if preflight("cpu value=1i\nmem value=2i\n", &permissions).is_ok() {
        authorized_work_runs += 1;
    }

    assert_eq!(authorized_work_runs, 0);
}

#[test]
fn denied_batch_emits_one_audit_event_for_its_first_canonical_denial() {
    let permissions = PermissionStore::new();
    grant_write(&permissions, "cpu");
    let audit = CapturingEmitter::new();

    assert_eq!(
        preflight_ilp_batch(
            &identity(DatabaseId::new(7)),
            DatabaseId::new(7),
            "cpu value=1i\nmem value=2i\n",
            &permissions,
            &RoleStore::new(),
            &audit,
        ),
        Err(IlpPreflightFailure::PermissionDenied)
    );
    assert_eq!(audit.recorded().len(), 1);
}

#[test]
fn read_only_collection_is_not_sufficient_for_ilp_ingest() {
    // ILP is write-only; read access is not applicable to ingestion.
    let permissions = PermissionStore::new();
    permissions
        .grant(
            "collection:7:9:cpu",
            "user:ingester",
            Permission::Read,
            "admin",
            None,
        )
        .expect("in-memory grant succeeds");

    assert_eq!(
        preflight("cpu value=1i\n", &permissions),
        Err(IlpPreflightFailure::PermissionDenied)
    );
}

#[test]
fn system_audit_log_measurement_is_denied_to_regular_ingester() {
    let permissions = PermissionStore::new();
    grant_write(&permissions, "_system.audit_log");
    let audit = ContextCapturingEmitter::new();

    assert_eq!(
        preflight_ilp_batch(
            &identity(DatabaseId::new(7)),
            DatabaseId::new(7),
            "_system.audit_log value=1i\n",
            &permissions,
            &RoleStore::new(),
            &audit,
        ),
        Err(IlpPreflightFailure::PermissionDenied)
    );
    let events = audit.recorded();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].event, AuditEvent::PermissionDenied);
    assert_eq!(events[0].source, "ingester");
    assert_eq!(events[0].auth_user_id, "7");
    assert_eq!(events[0].auth_user_name, "ingester");
    assert_eq!(events[0].tenant_id, Some(TenantId::new(9)));
}

#[test]
fn tenant_ten_write_grant_does_not_authorize_tenant_nine_ilp_ingest() {
    let permissions = PermissionStore::new();
    permissions
        .grant(
            "collection:7:10:cpu",
            "user:ingester",
            Permission::Write,
            "admin",
            None,
        )
        .expect("in-memory grant succeeds");

    assert_eq!(
        preflight("cpu value=1i\n", &permissions),
        Err(IlpPreflightFailure::PermissionDenied)
    );
}

#[test]
fn non_default_database_is_used_for_collection_authorization() {
    let permissions = PermissionStore::new();
    grant_write(&permissions, "cpu");
    let database_id = DatabaseId::new(7);
    let roles = RoleStore::new();

    // Database selection is handshake-bound; ILP payload does not select it.
    assert_eq!(
        preflight_ilp_batch(
            &identity(DatabaseId::DEFAULT),
            database_id,
            "cpu value=1i\n",
            &permissions,
            &roles,
            &NoopAuditEmitter,
        ),
        Err(IlpPreflightFailure::PermissionDenied)
    );
    let groups = preflight_ilp_batch(
        &identity(database_id),
        database_id,
        "cpu value=1i\n",
        &permissions,
        &roles,
        &NoopAuditEmitter,
    )
    .expect("the explicitly bound non-default database is authorized");

    assert_eq!(groups[0].measurement, "cpu");
}
