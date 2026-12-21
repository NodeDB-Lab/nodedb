use std::net::{IpAddr, Ipv4Addr};

use super::*;
use crate::control::security::audit::AuditEvent;
use crate::control::security::audit::restore::replay_after_crash;
use crate::control::security::auth_context::{AuthContext, generate_session_id};
use crate::control::security::identity::{AuthMethod, AuthenticatedIdentity, Role};
use crate::control::security::session_handle::ClientFingerprint;
use crate::types::TenantId;

fn fingerprint(tenant: u64, last_octet: u8) -> ClientFingerprint {
    ClientFingerprint::new(
        TenantId::new(tenant),
        IpAddr::V4(Ipv4Addr::new(10, 0, 0, last_octet)),
    )
}

#[tokio::test]
async fn session_handle_audit_entry_survives_a_crash() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(
        WalManager::open_for_testing(&dir.path().join("session-handle.wal")).expect("open WAL"),
    );
    let (dispatcher, _sides) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, Arc::clone(&wal)).expect("shared state");

    let identity = AuthenticatedIdentity::new_regular(
        1,
        "dave",
        TenantId::new(1),
        AuthMethod::ApiKey,
        vec![Role::ReadWrite],
        None,
        AuthenticatedIdentity::default_database_set(false),
    );
    let context = AuthContext::from_identity(&identity, generate_session_id().expect("session id"));
    let handle = state
        .session_handles
        .create(context, fingerprint(1, 5))
        .expect("create handle");
    // A different tenant fails every fingerprint mode, so the hook fires.
    let _ = state
        .session_handles
        .resolve(&handle, "conn-crash", &fingerprint(2, 5));

    let replayed = replay_after_crash(&wal);
    assert!(
        replayed.iter().any(|e| e.source == "session_handle"
            && e.event == AuditEvent::SessionHandleFingerprintMismatch),
        "the session-handle entry must replay after a crash: {replayed:?}"
    );
}

/// A state reopened on a durable catalog holds the tenant write marks
/// the previous session persisted, restore marks included.
#[tokio::test]
async fn reopened_state_resumes_persisted_tenant_marks() {
    use crate::control::state::tenant_marks::{MarkSite, TenantMarks};

    let dir = tempfile::tempdir().expect("tempdir");
    let catalog_path = dir.path().join("system.redb");
    {
        // The previous session: a restore write's mark, persisted.
        let credentials = CredentialStore::open(&catalog_path).expect("catalog");
        let marks = TenantMarks::default();
        marks.raise_restore(2, 1, 500, None, 77);
        marks
            .persist(credentials.catalog())
            .expect("persist the marks");
    }

    let wal = Arc::new(WalManager::open_for_testing(&dir.path().join("wal")).expect("open WAL"));
    let (dispatcher, _sides) = Dispatcher::new(1, 64);
    let credentials = Arc::new(CredentialStore::open(&catalog_path).expect("catalog"));
    let reopened = SharedState::new_with_credentials(dispatcher, wal, credentials, true)
        .expect("shared state");
    let marks = reopened.tenant_marks.get_all(2, 1);
    assert!(
        marks
            .iter()
            .any(|mark| mark.site == MarkSite::Restore && mark.restore_id == 77),
        "the persisted restore mark is held after the reopen: {marks:?}"
    );
}
