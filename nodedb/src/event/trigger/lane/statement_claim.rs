// SPDX-License-Identifier: BUSL-1.1

//! Per-write claim tracking so Event Plane `FOR EACH STATEMENT` triggers fire
//! once per write and scope instead of once per row.

use std::collections::HashMap;

use crate::control::security::catalog::trigger_types::TriggerExecutionMode;
use crate::control::trigger::DmlEvent;
use crate::event::cdc::CdcOffset;
use crate::event::trigger::dispatcher::{StatementScope, statement_scope};
use crate::event::types::WriteEvent;
use crate::types::{DatabaseId, TenantId};

/// Lease identifier `(group, term)`.
type Lease = (u64, u64);

#[derive(Debug, Clone, PartialEq, Eq)]
struct FiredScope {
    database_id: DatabaseId,
    tenant_id: TenantId,
    collection: String,
    event: DmlEvent,
    mode: TriggerExecutionMode,
}

impl FiredScope {
    fn matches(&self, scope: &StatementScope<'_>) -> bool {
        self.database_id == scope.database_id
            && self.tenant_id == scope.tenant_id
            && self.event == scope.event
            && self.mode == scope.mode
            && self.collection == scope.collection
    }

    fn from_scope(scope: &StatementScope<'_>) -> Self {
        Self {
            database_id: scope.database_id,
            tenant_id: scope.tenant_id,
            collection: scope.collection.to_owned(),
            event: scope.event,
            mode: scope.mode,
        }
    }
}

#[derive(Debug)]
struct FiredStatements {
    lease: Lease,
    write: (u64, u64),
    scopes: Vec<FiredScope>,
}

/// Tracks which statement-granularity trigger scopes already fired for the
/// current write of each partition under its active lease.
#[derive(Debug, Default)]
pub(super) struct StatementClaims {
    by_partition: HashMap<u32, FiredStatements>,
}

impl StatementClaims {
    /// Claim statement-trigger firing for `event` at `position` on `partition`
    /// under `lease`. Returns `true` for the first row event of each distinct
    /// `(database_id, tenant_id, collection, event, mode)` within `(epoch, index)`.
    pub(super) fn claim(
        &mut self,
        partition: u32,
        lease: Lease,
        position: CdcOffset,
        event: &WriteEvent,
    ) -> bool {
        let Some(scope) = statement_scope(event) else {
            return false;
        };
        let write = (position.epoch, position.index);
        match self.by_partition.get_mut(&partition) {
            Some(entry) if entry.lease == lease && entry.write == write => {
                if entry.scopes.iter().any(|fired| fired.matches(&scope)) {
                    false
                } else {
                    entry.scopes.push(FiredScope::from_scope(&scope));
                    true
                }
            }
            _ => {
                self.by_partition.insert(
                    partition,
                    FiredStatements {
                        lease,
                        write,
                        scopes: vec![FiredScope::from_scope(&scope)],
                    },
                );
                true
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::types::{EventSource, WriteOp};

    #[test]
    fn statement_triggers_claim_once_per_write_and_scope() {
        let mut claims = StatementClaims::default();
        let lease = (1, 4);
        let mut insert_event =
            crate::event::test_utils::write_event_in(DatabaseId::DEFAULT, "orders");
        insert_event.op = WriteOp::Insert;
        insert_event.source = EventSource::User;

        assert!(claims.claim(2, lease, CdcOffset::data_event(0, 10, 1), &insert_event));
        assert!(!claims.claim(2, lease, CdcOffset::data_event(0, 10, 2), &insert_event));
        assert!(!claims.claim(2, lease, CdcOffset::data_event(0, 10, 3), &insert_event));

        let mut update_event = insert_event.clone();
        update_event.op = WriteOp::Update;
        assert!(claims.claim(2, lease, CdcOffset::data_event(0, 10, 4), &update_event));
        assert!(!claims.claim(2, lease, CdcOffset::data_event(0, 10, 5), &update_event));

        // Next write index and new lease each claim again.
        assert!(claims.claim(2, lease, CdcOffset::data_event(0, 11, 1), &insert_event));
        assert!(claims.claim(2, (1, 5), CdcOffset::data_event(0, 11, 2), &insert_event));
    }
}
