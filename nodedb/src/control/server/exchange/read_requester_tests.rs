use super::*;

#[tokio::test]
async fn for_statement_carries_the_identity_roles_and_no_map_outside_a_scope() {
    use crate::control::security::identity::{AuthMethod, Role};
    let identity = AuthenticatedIdentity::new_regular(
        7,
        "alice",
        crate::types::TenantId::new(1),
        AuthMethod::Trust,
        vec![Role::Custom("support".to_string())],
        None,
        AuthenticatedIdentity::default_database_set(false),
    );
    let requester = ReadRequester::for_statement(&identity);
    assert_eq!(requester.roles, ["support"]);
    assert!(requester.sequences.is_none());
}

/// Inside a statement scope the map is the session's own, so a value
/// recorded through it is the session's `currval`.
#[tokio::test]
async fn inside_a_statement_scope_the_map_is_the_sessions_own() {
    use crate::control::server::shared::session::{SessionStore, conn_scope, read_scope};
    let addr: std::net::SocketAddr = ([127, 0, 0, 1], 5001).into();
    let sessions = Arc::new(SessionStore::new());
    sessions.ensure_session(addr);
    conn_scope::scoped(async {
        let _scope = read_scope::enter(&sessions, addr.into());
        let requester = ReadRequester::for_roles(Vec::new());
        let map = requester.sequences.expect("the session's currval map");
        map.record(1, 1, "s", 9);
        let session_map = sessions.sequence_values(addr).expect("the session");
        assert_eq!(session_map.last(1, 1, "s"), Some(9));
    })
    .await;
}

#[test]
fn for_roles_keeps_the_roles() {
    let requester = ReadRequester::for_roles(vec!["support".to_string()]);
    assert_eq!(requester.roles, ["support"]);
    assert!(requester.sequences.is_none());
}
