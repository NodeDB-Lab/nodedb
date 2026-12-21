use super::*;
use crate::control::security::identity::{AuthMethod, AuthenticatedIdentity};
use crate::types::TenantId;

const NOW_MS: u64 = 1_000_000;
const WINDOW_SECS: u64 = 300;

fn session_with_expiry(expiry_ms: Option<u64>) -> SyncSession {
    let mut identity = AuthenticatedIdentity::new_regular(
        1,
        "bearer",
        TenantId::new(1),
        AuthMethod::ApiKey,
        Vec::new(),
        None,
        AuthenticatedIdentity::default_database_set(false),
    );
    identity.token_expiry_ms = expiry_ms;
    let mut session = SyncSession::new("s".into());
    session.identity = Some(identity);
    session
}

#[test]
fn one_hint_goes_out_per_token() {
    let near = Some(NOW_MS + 60_000);
    let mut session = session_with_expiry(near);

    let hint = session
        .token_refresh_hint(WINDOW_SECS, NOW_MS)
        .expect("a token inside the window draws a hint");
    assert_eq!(hint.msg_type, SyncMessageType::TokenRefreshRequired);
    let body: TokenRefreshRequiredMsg = hint.decode_body().expect("decode hint");
    assert_eq!(body.expires_in_secs, 60);
    assert!(session.token_refresh_hint(WINDOW_SECS, NOW_MS).is_none());

    // A rotation onto a token that also nears its expiry hints again, even
    // when the replacement token shares the same expiry window.
    if let Some(identity) = session.identity.as_mut() {
        identity.token_expiry_ms = Some(NOW_MS + 120_000);
    }
    assert!(session.token_refresh_hint(WINDOW_SECS, NOW_MS).is_some());

    session.refresh_hinted_expiry_ms = None;
    assert!(session.token_refresh_hint(WINDOW_SECS, NOW_MS).is_some());
}

#[test]
fn no_hint_goes_out_for_a_healthy_or_absent_expiry() {
    let mut healthy = session_with_expiry(Some(NOW_MS + 3_600_000));
    assert!(healthy.token_refresh_hint(WINDOW_SECS, NOW_MS).is_none());
    let mut no_token = session_with_expiry(None);
    assert!(no_token.token_refresh_hint(WINDOW_SECS, NOW_MS).is_none());
    let mut unauthenticated = SyncSession::new("s".into());
    assert!(
        unauthenticated
            .token_refresh_hint(WINDOW_SECS, NOW_MS)
            .is_none()
    );
}
