// SPDX-License-Identifier: BUSL-1.1

//! The session state of the requester a distributed read runs for.
//!
//! A set-operation branch evaluates its Control-Plane computed columns
//! during plan resolution, before the statement's response is shaped. It
//! reads the same session state the response shaper reads for a plain
//! SELECT: the connection's `currval` map and the requester's roles.

use std::sync::Arc;

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::sequence::SessionSequenceValues;
use crate::control::server::shared::session::read_scope::current_sequence_values;

/// The requester's session state a coordinator-evaluated column reads.
#[derive(Debug, Clone)]
pub struct ReadRequester {
    /// The connection's `currval` map. `None` on a transport with no session
    /// state, where `currval` reports that no `nextval` ran.
    pub sequences: Option<Arc<SessionSequenceValues>>,
    /// The requester's roles, matched against column redaction policies.
    pub roles: Vec<String>,
}

impl ReadRequester {
    /// The requester of the statement running on this connection.
    ///
    /// The `currval` map is the one the statement scope installed, so it is
    /// the same map the response shaper reads for a plain SELECT. The roles
    /// are the ones the statement's `AuthContext` carries.
    pub fn for_statement(identity: &AuthenticatedIdentity) -> Self {
        Self::for_roles(identity.role_names())
    }

    /// The requester of the statement running on this connection, named by
    /// its role names: a gateway route carries the roles, not the identity.
    pub fn for_roles(roles: Vec<String>) -> Self {
        Self {
            sequences: current_sequence_values(),
            roles,
        }
    }
}

#[cfg(test)]
mod tests {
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
}
