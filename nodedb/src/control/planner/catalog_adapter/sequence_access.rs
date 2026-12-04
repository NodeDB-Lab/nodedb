// SPDX-License-Identifier: BUSL-1.1

//! Sequence accessor bodies behind `OriginCatalog`'s `SqlCatalog` methods.
//!
//! `nextval` advances the node counter AND records the value in the calling
//! session's map, and `setval` records the value it set. `currval` reads only
//! that session map, so one session never reports another session's
//! allocation.

use nodedb_sql::SqlError;

use crate::control::sequence::SequenceRegistry;
use crate::control::sequence::error_map::{map_sequence_error, undefined_sequence};

use super::adapter::OriginCatalog;

/// The value a sequence function takes while describing. Only its type
/// reaches the client.
const DESCRIBE_PLACEHOLDER: i64 = 0;

impl OriginCatalog {
    /// Advance `name` and record the value as this session's `currval`.
    pub(super) fn advance_sequence(&self, name: &str) -> Result<i64, SqlError> {
        let registry = self.require_sequence_registry()?;
        if self.describing {
            return self.describe_placeholder(registry, name);
        }
        if self.read_only_transaction {
            return Err(SqlError::ReadOnlyTransaction {
                statement: "nextval()".to_owned(),
            });
        }
        let database_id = self.database_id.as_u64();
        let value = registry
            .nextval(database_id, self.tenant_id, name)
            .map_err(|e| map_sequence_error(name, e))?;
        if let Some(session) = &self.session_sequences {
            session.record(database_id, self.tenant_id, name, value);
        }
        Ok(value)
    }

    /// The last value THIS SESSION obtained from `nextval` on `name`.
    pub(super) fn session_sequence_value(&self, name: &str) -> Result<i64, SqlError> {
        // The sequence must exist before its absence from the session map can
        // mean "not yet called in this session" rather than "no such object".
        let registry = self.require_sequence_registry()?;
        if self.describing {
            return self.describe_placeholder(registry, name);
        }
        if !registry.exists(self.database_id.as_u64(), self.tenant_id, name) {
            return Err(undefined_sequence(name));
        }
        self.session_sequences
            .as_ref()
            .and_then(|session| session.last(self.database_id.as_u64(), self.tenant_id, name))
            .ok_or_else(|| SqlError::ObjectNotInPrerequisiteState {
                object: name.to_string(),
                detail: format!(
                    "currval of sequence \"{name}\" is not yet defined in this session"
                ),
            })
    }

    /// Position `name` so the next `nextval` returns `value + increment`,
    /// and record `value` as this session's `currval`: a two-argument
    /// `setval` marks the value called, as in PostgreSQL.
    pub(super) fn position_sequence(&self, name: &str, value: i64) -> Result<i64, SqlError> {
        let registry = self.require_sequence_registry()?;
        if self.describing {
            return self.describe_placeholder(registry, name).map(|_| value);
        }
        if self.read_only_transaction {
            return Err(SqlError::ReadOnlyTransaction {
                statement: "setval()".to_owned(),
            });
        }
        let database_id = self.database_id.as_u64();
        let value = registry
            .setval(database_id, self.tenant_id, name, value)
            .map_err(|e| map_sequence_error(name, e))?;
        if let Some(session) = &self.session_sequences {
            session.record(database_id, self.tenant_id, name, value);
        }
        Ok(value)
    }

    /// What a sequence function resolves to while describing: the same type
    /// as its real value, for a sequence that exists.
    fn describe_placeholder(
        &self,
        registry: &SequenceRegistry,
        name: &str,
    ) -> Result<i64, SqlError> {
        if registry.exists(self.database_id.as_u64(), self.tenant_id, name) {
            Ok(DESCRIBE_PLACEHOLDER)
        } else {
            Err(undefined_sequence(name))
        }
    }

    fn require_sequence_registry(&self) -> Result<&SequenceRegistry, SqlError> {
        self.sequence_registry
            .as_deref()
            .ok_or_else(|| SqlError::ObjectNotInPrerequisiteState {
                object: "sequence".into(),
                detail: "sequence access unavailable: this planner holds no sequence registry"
                    .into(),
            })
    }
}
