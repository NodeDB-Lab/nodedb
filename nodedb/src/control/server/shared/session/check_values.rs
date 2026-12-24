// SPDX-License-Identifier: BUSL-1.1

//! The subquery `CHECK` values one statement reads once.
//!
//! A statement that stages many rows judges each of them against the same
//! subquery. The session keeps the values of the first read and hands them to
//! the statement's later rows, while a second read is certain to answer the
//! same: one statement, one transaction snapshot, one reader, one catalog.
//!
//! The snapshot hides every concurrent commit, so only the transaction's own
//! writes move the rows a subquery reads. A buffered write drops the values
//! that read a collection it touches. A write staged on the Data Plane alone
//! and a savepoint rollback drop them all. So a `CHECK` that reads its own
//! collection judges each row against the rows staged ahead of it.
//!
//! The first read joined the transaction's read set, which covers every row
//! judged by its values.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Instant;

use nodedb_physical::physical_plan::{PhysicalPlan, written_collections};
use nodedb_types::Value;

use crate::control::gateway::version_set::touched_collections;
use crate::control::security::identity::{AuthenticatedIdentity, Role};
use crate::control::server::shared::authorization::requirements::{
    AuthorizationRequirement, plan_requirements,
};
use crate::control::wal_replication::transaction_redo::sum_targets::redo_sum_targets;
use crate::types::{DatabaseId, TenantId, TxnId};

use super::connection::SessionId;
use super::state::TransactionState;
use super::store::SessionStore;
use super::txn_snapshot::TxnSnapshotCut;

/// What a second read of one subquery must share with the first to answer
/// the same values, besides the transaction's own writes.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ReadScope {
    txn_id: TxnId,
    snapshot: TxnSnapshotCut,
    /// The deadline instant the running statement fixed at its start.
    statement: Option<Instant>,
    schema_version: u64,
    /// DDL the transaction buffered. It changes the catalog the read plans
    /// under with no schema version of its own.
    buffered_ddl: usize,
}

/// Who a subquery ran as.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Reader {
    user_id: u64,
    username: String,
    tenant_id: TenantId,
    roles: Vec<Role>,
    superuser: bool,
    api_key_id: Option<String>,
}

impl Reader {
    fn of(identity: &AuthenticatedIdentity) -> Self {
        Self {
            user_id: identity.user_id,
            username: identity.username.clone(),
            tenant_id: identity.tenant_id,
            roles: identity.roles.clone(),
            superuser: identity.is_superuser(),
            api_key_id: identity.api_key_id.clone(),
        }
    }
}

/// Names the values of one subquery in the running statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CheckValuesKey {
    scope: ReadScope,
    reader: Reader,
    database_id: DatabaseId,
    values_sql: String,
}

/// The collections a subquery read, or `None` when its plans do not name all
/// of them. Values with unnamed sources are never kept.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CheckSources(Option<BTreeSet<String>>);

impl CheckSources {
    pub(crate) fn none_read() -> Self {
        Self(Some(BTreeSet::new()))
    }

    /// Add every collection `plan` reads.
    pub(crate) fn add(&mut self, plan: &PhysicalPlan) {
        let Some(sources) = &mut self.0 else {
            return;
        };
        let mut named = false;
        for requirement in plan_requirements(plan) {
            match requirement {
                AuthorizationRequirement::Collection { collection, .. } => {
                    named = true;
                    sources.insert(collection);
                }
                AuthorizationRequirement::Tenant { .. } => {
                    self.0 = None;
                    return;
                }
            }
        }
        if !named {
            self.0 = None;
        }
    }
}

#[derive(Debug)]
struct KeptValues {
    key: CheckValuesKey,
    sources: BTreeSet<String>,
    values: Arc<[Value]>,
}

/// The subquery values a session keeps for its running statement.
#[derive(Debug, Default)]
pub struct StatementCheckValues(Vec<KeptValues>);

impl StatementCheckValues {
    /// Forget every value.
    pub(super) fn clear(&mut self) {
        self.0.clear();
    }

    /// Forget the values `plan` can change: those read from a collection it
    /// touches, or all of them when its plan does not name every collection
    /// it writes.
    pub(super) fn forget_written(&mut self, plan: &PhysicalPlan) {
        if self.0.is_empty() {
            return;
        }
        let names_its_writes = matches!(
            plan,
            PhysicalPlan::Document(_)
                | PhysicalPlan::Kv(_)
                | PhysicalPlan::Columnar(_)
                | PhysicalPlan::Timeseries(_)
                | PhysicalPlan::Spatial(_)
                | PhysicalPlan::Vector(_)
        );
        // A row that feeds a materialized sum also writes the sum's target.
        if !names_its_writes || !redo_sum_targets(std::slice::from_ref(plan)).is_empty() {
            self.clear();
            return;
        }
        let mut written = touched_collections(plan);
        written.extend(written_collections(std::slice::from_ref(plan)));
        self.0
            .retain(|kept| !written.iter().any(|name| kept.sources.contains(name)));
    }

    fn get(&self, key: &CheckValuesKey) -> Option<Arc<[Value]>> {
        self.0
            .iter()
            .find(|kept| kept.key == *key)
            .map(|kept| Arc::clone(&kept.values))
    }

    /// Keep `values`, and drop the values of any other statement.
    fn keep(&mut self, key: CheckValuesKey, sources: BTreeSet<String>, values: Arc<[Value]>) {
        self.0
            .retain(|kept| kept.key.scope == key.scope && kept.key != key);
        self.0.push(KeptValues {
            key,
            sources,
            values,
        });
    }
}

impl SessionStore {
    /// The key of `values_sql`, read as `identity` by the running statement
    /// of `id`. `None` outside a transaction with a snapshot.
    pub(crate) fn check_values_key(
        &self,
        id: SessionId,
        schema_version: u64,
        identity: &AuthenticatedIdentity,
        database_id: DatabaseId,
        values_sql: &str,
    ) -> Option<CheckValuesKey> {
        Some(CheckValuesKey {
            scope: ReadScope {
                txn_id: self.tx_id(id)?,
                snapshot: self.tx_snapshot(id)?,
                statement: super::deadline::current(),
                schema_version,
                buffered_ddl: super::ddl_buffer::buffer_len(),
            },
            reader: Reader::of(identity),
            database_id,
            values_sql: values_sql.to_owned(),
        })
    }

    /// The values kept under `key`.
    pub(crate) fn kept_check_values(
        &self,
        id: SessionId,
        key: &CheckValuesKey,
    ) -> Option<Arc<[Value]>> {
        self.read_session(id, |session| session.tx_check_values.get(key))
            .flatten()
    }

    /// Keep `values` for the later rows of the running statement. Values
    /// whose sources are not all named are not kept.
    pub(crate) fn keep_check_values(
        &self,
        id: SessionId,
        key: CheckValuesKey,
        sources: CheckSources,
        values: Arc<[Value]>,
    ) {
        let Some(sources) = sources.0 else {
            return;
        };
        self.write_session(id, |session| {
            if session.tx_state == TransactionState::InBlock {
                session.tx_check_values.keep(key, sources, values);
            }
        });
    }

    /// Forget the values of the statement that ended. A runner whose
    /// statements share one deadline calls this between them.
    pub(crate) fn end_statement_check_values(&self, id: SessionId) {
        self.write_session(id, |session| session.tx_check_values.clear());
    }
}

#[cfg(test)]
#[path = "check_values_tests.rs"]
mod tests;
