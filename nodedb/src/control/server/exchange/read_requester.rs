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
#[path = "read_requester_tests.rs"]
mod tests;
