use super::*;

fn reject(refusal: RowPushRefusal) -> RowPushRejectMsg {
    RowPushRejectMsg {
        collection: "cfg".into(),
        document_id: "k1".into(),
        sequence: 3,
        peer_id: 9,
        refusal,
    }
}

#[test]
fn a_malformed_row_is_dead_lettered_as_a_malformed_delta() {
    let session = SyncSession::new("row-push-reject".to_string());
    let entry = session.row_push_reject_entry(&reject(RowPushRefusal::Malformed {
        detail: "not a row map".into(),
    }));
    assert_eq!(entry.collection, "cfg");
    assert_eq!(entry.document_id, "k1");
    assert_eq!(entry.mutation_id, 3);
    assert_eq!(entry.peer_id, 9);
    assert_eq!(
        entry.violation_type,
        ViolationType::MalformedDelta {
            detail: "not a row map".into()
        }
    );
}

fn session_with_roles(roles: Vec<crate::control::security::identity::Role>) -> SyncSession {
    use crate::control::security::identity::{AuthMethod, AuthenticatedIdentity};
    let mut session = SyncSession::new("row-push-reject".to_string());
    session.identity = Some(AuthenticatedIdentity::new_regular(
        5,
        "principal",
        crate::types::TenantId::new(1),
        AuthMethod::ApiKey,
        roles,
        None,
        AuthenticatedIdentity::default_database_set(false),
    ));
    session.authenticated = true;
    session
}

#[test]
fn a_refused_definition_notice_marks_its_family_for_a_tenant_admin() {
    use crate::control::security::identity::Role;
    let admin = session_with_roles(vec![Role::TenantAdmin]);
    let mut refused = reject(RowPushRefusal::Malformed {
        detail: "not a row map".into(),
    });
    refused.collection = DefinitionFamily::Schedules.collection().into();
    assert_eq!(
        admin.refused_definition_family(&refused),
        Some(DefinitionFamily::Schedules)
    );

    let reader = session_with_roles(vec![Role::ReadWrite]);
    assert_eq!(reader.refused_definition_family(&refused), None);
}

#[test]
fn a_refused_user_row_marks_no_family() {
    use crate::control::security::identity::Role;
    let admin = session_with_roles(vec![Role::TenantAdmin]);
    let refused = reject(RowPushRefusal::Malformed {
        detail: "not a row map".into(),
    });
    assert_eq!(admin.refused_definition_family(&refused), None);
}

#[test]
fn a_failed_apply_is_dead_lettered_as_a_constraint_violation() {
    let session = SyncSession::new("row-push-reject".to_string());
    let entry = session.row_push_reject_entry(&reject(RowPushRefusal::ApplyFailed {
        detail: "storage full".into(),
    }));
    assert_eq!(
        entry.violation_type,
        ViolationType::ConstraintViolation {
            detail: "storage full".into()
        }
    );
}
