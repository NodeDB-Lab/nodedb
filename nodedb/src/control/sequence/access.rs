// SPDX-License-Identifier: BUSL-1.1

//! Session-scoped sequence accessor evaluation for the response shaper.
//!
//! A SELECT-list accessor over a relation runs once per output row on the
//! Control Plane, after the Data Plane returns the rows. Each call resolves
//! against the node registry and the calling session's `currval` map with
//! the same semantics the plan-time catalog adapter applies to a constant
//! `SELECT nextval('s')`.

use std::sync::Arc;

use nodedb_types::{DatabaseId, TenantId};

use super::error_map::sequence_error_to_error;
use super::registry::SequenceRegistry;
use super::session_values::SessionSequenceValues;
use crate::control::state::SharedState;

/// Session-scoped sequence accessor evaluation for the response shaper.
pub trait SequenceAccess {
    /// Advance `name` and record the value as this session's `currval`.
    fn nextval(&self, name: &str) -> crate::Result<i64>;
    /// The last value THIS SESSION obtained from `nextval` on `name`.
    fn currval(&self, name: &str) -> crate::Result<i64>;
    /// Position `name` so the next `nextval` returns `value + increment`,
    /// and record `value` as this session's `currval`, as PostgreSQL's
    /// two-argument `setval` does.
    fn setval(&self, name: &str, value: i64) -> crate::Result<i64>;
    /// The session this access records into, so a caller can give it values
    /// another node drew. `None` for an access with no session to record.
    fn recorder(&self) -> Option<&(dyn SequenceRecorder + Sync)> {
        None
    }
}

/// A session that takes sequence values its statement obtained on another
/// node. It draws no value.
pub trait SequenceRecorder {
    /// Record `value` as this session's `currval` of `name`: a `nextval`
    /// result or a `setval` value. A recorder with no session state records
    /// nothing.
    fn record_obtained(&self, name: &str, value: i64);
    /// This session's `currval` of `name`, or `None` when it holds none.
    fn obtained(&self, name: &str) -> Option<i64>;
}

/// [`SequenceAccess`] over one session's view of the node registry.
///
/// `session` is `None` on a transport with no session state (HTTP): `nextval`
/// still advances the registry, and `currval` reports that this session never
/// called `nextval`, matching the plan-time adapter's behavior for the same
/// caller.
pub struct SessionSequenceAccess<'a> {
    registry: &'a SequenceRegistry,
    session: Option<Arc<SessionSequenceValues>>,
    database_id: DatabaseId,
    tenant_id: TenantId,
    read_only: bool,
}

impl<'a> SessionSequenceAccess<'a> {
    pub fn new(
        registry: &'a SequenceRegistry,
        session: Option<Arc<SessionSequenceValues>>,
        database_id: DatabaseId,
        tenant_id: TenantId,
    ) -> Self {
        Self {
            registry,
            session,
            database_id,
            tenant_id,
            read_only: false,
        }
    }

    /// Build over `state`'s sequence registry for one request's session,
    /// database, and tenant scope. Every call site (pgwire task/finish,
    /// native `sql_loop`, HTTP materialized/ndjson) derives its accessor
    /// from these same four inputs; this is the one constructor for that.
    pub fn for_session(
        state: &'a SharedState,
        session: Option<Arc<SessionSequenceValues>>,
        database_id: DatabaseId,
        tenant_id: TenantId,
    ) -> Self {
        Self::new(&state.sequence_registry, session, database_id, tenant_id)
    }

    /// Enforce read-only transaction checks (`25006`) on mutating calls
    /// (`nextval`, `setval`).
    pub fn with_read_only(mut self, read_only: bool) -> Self {
        self.read_only = read_only;
        self
    }

    /// The same session's access, scoped to `database_id`.
    pub fn in_database(&self, database_id: DatabaseId) -> Self {
        Self {
            registry: self.registry,
            session: self.session.clone(),
            database_id,
            tenant_id: self.tenant_id,
            read_only: self.read_only,
        }
    }
}

impl SequenceAccess for SessionSequenceAccess<'_> {
    fn nextval(&self, name: &str) -> crate::Result<i64> {
        if self.read_only {
            return Err(crate::Error::ReadOnlyTransaction {
                statement: "nextval()".to_owned(),
            });
        }
        let database_id = self.database_id.as_u64();
        let tenant_id = self.tenant_id.as_u64();
        let value = self
            .registry
            .nextval(database_id, tenant_id, name)
            .map_err(|e| sequence_error_to_error(name, e))?;
        if let Some(session) = &self.session {
            session.record(database_id, tenant_id, name, value);
        }
        Ok(value)
    }

    fn currval(&self, name: &str) -> crate::Result<i64> {
        let database_id = self.database_id.as_u64();
        let tenant_id = self.tenant_id.as_u64();
        // The sequence must exist before its absence from the session map can
        // mean "not yet called in this session" rather than "no such object".
        if !self.registry.exists(database_id, tenant_id, name) {
            return Err(crate::Error::UndefinedObject {
                kind: "sequence",
                name: name.to_string(),
            });
        }
        self.session
            .as_ref()
            .and_then(|session| session.last(database_id, tenant_id, name))
            .ok_or_else(|| crate::Error::ObjectNotInPrerequisiteState {
                object: name.to_string(),
                detail: format!(
                    "currval of sequence \"{name}\" is not yet defined in this session"
                ),
            })
    }

    fn setval(&self, name: &str, value: i64) -> crate::Result<i64> {
        if self.read_only {
            return Err(crate::Error::ReadOnlyTransaction {
                statement: "setval()".to_owned(),
            });
        }
        let value = self
            .registry
            .setval(
                self.database_id.as_u64(),
                self.tenant_id.as_u64(),
                name,
                value,
            )
            .map_err(|e| sequence_error_to_error(name, e))?;
        self.record_obtained(name, value);
        Ok(value)
    }

    fn recorder(&self) -> Option<&(dyn SequenceRecorder + Sync)> {
        Some(self)
    }
}

impl SequenceRecorder for SessionSequenceAccess<'_> {
    fn record_obtained(&self, name: &str, value: i64) {
        if let Some(session) = &self.session {
            session.record(
                self.database_id.as_u64(),
                self.tenant_id.as_u64(),
                name,
                value,
            );
        }
    }

    fn obtained(&self, name: &str) -> Option<i64> {
        self.session.as_ref().and_then(|session| {
            session.last(self.database_id.as_u64(), self.tenant_id.as_u64(), name)
        })
    }
}

#[cfg(test)]
#[path = "access_tests.rs"]
mod tests;
