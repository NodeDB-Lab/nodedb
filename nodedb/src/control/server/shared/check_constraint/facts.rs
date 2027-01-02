// SPDX-License-Identifier: BUSL-1.1

//! Reads the values a write's subquery `CHECK`s compare against.
//!
//! The Control Plane runs each subquery in the write's transaction: at its
//! snapshot, over its own staged rows, with the writer's rights and row
//! policies. The read joins the transaction's read set, so a concurrent change
//! of the rows it read fails COMMIT with `40001`. The Data Plane then judges
//! every post-image of the write against the values.
//!
//! One statement runs a subquery once and judges its later rows by the same
//! values. It runs the subquery again after the transaction wrote a collection
//! the subquery reads (`session::check_values`).

use std::collections::HashSet;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use nodedb_physical::physical_plan::CheckFacts;
use nodedb_types::Value;

use super::index::{SubqueryCheck, subquery_checks};
use super::subquery::CheckSubquery;
use super::written_rows::row_writing_collections;
use crate::bridge::envelope::{ErrorCode, PhysicalPlan, Status};
use crate::control::gateway::version_set::touched_collections;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::security::request_scope::RequestAuthScope;
use crate::control::sequence::SessionSequenceAccess;
use crate::control::server::response_shape::compose::{ShapeOutcome, shape_response_materialized};
use crate::control::server::response_shape::request::MaterializedShapeRequest;
use crate::control::server::response_shape::types::describe_plan;
use crate::control::server::shared::ddl::neutral::planning::plan_authorized_sql_with_snapshot;
use crate::control::server::shared::response_payload::payload_or_typed_error;
use crate::control::server::shared::session::check_values::CheckSources;
use crate::control::server::shared::session::record_reads::{
    ResponseReads, record_reads_for_response,
};
use crate::control::server::shared::session::txn_snapshot::ensure_txn_snapshot;
use crate::control::server::shared::session::{SessionId, SessionStore, TxnSnapshotCut};
use crate::control::server::shared::statement_exec::dispatch::dispatch_statement_task;
use crate::control::state::SharedState;
use crate::types::DatabaseId;
use nodedb_physical::physical_task::PhysicalTask;

/// The most bytes the values of one `CHECK` take in a write's plan.
const MAX_CHECK_VALUES_BYTES: usize = 4 * 1024 * 1024;

type FactsFuture<'a> = Pin<Box<dyn Future<Output = crate::Result<Vec<CheckFacts>>> + Send + 'a>>;

/// The values of every subquery `CHECK` that judges a row of `task`, read in
/// the session's open transaction as `identity`. Empty for a write no such
/// `CHECK` judges.
///
/// Boxed, because the subquery's own dispatch can reach the staging gate that
/// calls this.
pub(crate) fn resolve_check_facts<'a>(
    state: &'a SharedState,
    identity: &'a AuthenticatedIdentity,
    sessions: &'a SessionStore,
    session_id: SessionId,
    task: &'a PhysicalTask,
) -> FactsFuture<'a> {
    Box::pin(async move {
        let mut facts = Vec::new();
        for collection in row_writing_collections(&task.plan) {
            let Some(checks) =
                subquery_checks(state, task.database_id, task.tenant_id, &collection)?
            else {
                continue;
            };
            let reader = FactsReader {
                state,
                sessions,
                session_id,
                identity,
                database_id: task.database_id,
            };
            for check in checks.iter() {
                facts.push(reader.facts_of(check).await?);
            }
        }
        Ok(facts)
    })
}

struct FactsReader<'a> {
    state: &'a SharedState,
    sessions: &'a SessionStore,
    session_id: SessionId,
    identity: &'a AuthenticatedIdentity,
    database_id: DatabaseId,
}

impl FactsReader<'_> {
    async fn facts_of(&self, check: &SubqueryCheck) -> crate::Result<CheckFacts> {
        let subquery =
            check
                .subquery
                .as_ref()
                .map_err(|detail| crate::Error::FeatureNotSupported {
                    detail: format!(
                        "CHECK constraint '{}' cannot be judged: {detail}. Drop the constraint \
                         and add a supported one",
                        check.name
                    ),
                })?;
        Ok(CheckFacts {
            constraint: check.name.clone(),
            check_sql: check.check_sql.clone(),
            values: Value::Array(self.values_of(&check.name, subquery).await?.to_vec()),
        })
    }

    /// The subquery's values: those the running statement read, else a read.
    async fn values_of(
        &self,
        constraint: &str,
        subquery: &CheckSubquery,
    ) -> crate::Result<Arc<[Value]>> {
        let snapshot = ensure_txn_snapshot(self.sessions, self.session_id, self.state).await?;
        // Taken before the read, so a catalog change during it leaves the
        // kept values unread.
        let key = self.sessions.check_values_key(
            self.session_id,
            self.state.schema_version.current(),
            self.identity,
            self.database_id,
            &subquery.values_sql,
        );
        if let Some(key) = &key
            && let Some(values) = self.sessions.kept_check_values(self.session_id, key)
        {
            return Ok(values);
        }
        let (values, sources) = self.read_values(constraint, subquery, snapshot).await?;
        let values: Arc<[Value]> = values.into();
        if let Some(key) = key {
            self.sessions
                .keep_check_values(self.session_id, key, sources, Arc::clone(&values));
        }
        Ok(values)
    }

    /// Run the subquery at `snapshot` and keep each distinct value once.
    /// Also answers the collections it read.
    async fn read_values(
        &self,
        constraint: &str,
        subquery: &CheckSubquery,
        snapshot: Option<TxnSnapshotCut>,
    ) -> crate::Result<(Vec<Value>, CheckSources)> {
        let (tasks, output_schema, lease_scope) = plan_authorized_sql_with_snapshot(
            self.state,
            self.identity,
            &subquery.values_sql,
            self.database_id,
            snapshot,
        )
        .await
        .map_err(|error| error.in_context(&format!("CHECK constraint '{constraint}'")))?;
        lease_scope.check_not_revoked()?;

        let shared = self.state.self_arc()?;
        let sequences = SessionSequenceAccess::for_session(
            self.state,
            None,
            self.database_id,
            self.identity.tenant_id,
        );
        let mut values = DistinctValues::new(constraint);
        let mut sources = CheckSources::none_read();
        lease_scope
            .guard(async {
                for mut task in tasks {
                    self.refuse_redacted_values(constraint, subquery, &task.plan)?;
                    sources.add(&task.plan);
                    task.txn_id = self.sessions.tx_id(self.session_id);
                    let plan = task.plan.clone();
                    let answered = dispatch_statement_task(&shared, self.identity, task).await?;
                    let response = answered.response;
                    let missing = response.status == Status::NotFound
                        || response.error_code.as_deref() == Some(&ErrorCode::NotFound);
                    if response.status == Status::Ok || missing {
                        record_reads_for_response(
                            self.state,
                            self.sessions,
                            self.session_id,
                            self.identity.tenant_id,
                            ResponseReads {
                                plan: &plan,
                                read_vshards: &response.read_vshards,
                                found: response.status == Status::Ok,
                                read_surrogates: response.read_surrogates.as_deref(),
                                distributed_reads: &answered.distributed_reads,
                            },
                        )
                        .await;
                    }
                    if missing {
                        continue;
                    }
                    let payload = payload_or_typed_error(response)?;
                    let shaped = shape_response_materialized(MaterializedShapeRequest {
                        payload: &payload,
                        found: true,
                        plan: &plan,
                        plan_kind: describe_plan(&plan),
                        projection: Some(&output_schema),
                        state: self.state,
                        database_id: self.database_id,
                        tenant_id: self.identity.tenant_id,
                        redaction: None,
                        sequences: Some(&sequences),
                    })
                    .await?;
                    let ShapeOutcome::Rows(rows) = shaped else {
                        return Err(crate::Error::Internal {
                            detail: format!(
                                "the subquery of CHECK constraint '{constraint}' answered no rows \
                                 shape"
                            ),
                        });
                    };
                    let keys = rows.cell_keys();
                    let [key] = keys.as_slice() else {
                        return Err(crate::Error::Internal {
                            detail: format!(
                                "the subquery of CHECK constraint '{constraint}' answered {} \
                                 columns, not one",
                                keys.len()
                            ),
                        });
                    };
                    for mut row in rows.rows {
                        values.add(row.remove(key).unwrap_or(Value::Null))?;
                    }
                }
                Ok::<(), crate::Error>(())
            })
            .await??;
        Ok((values.values, sources))
    }

    /// Refuse a subquery whose values a redaction rule hides from the writer.
    /// The masked value is not the stored one, so it cannot judge a row.
    fn refuse_redacted_values(
        &self,
        constraint: &str,
        subquery: &CheckSubquery,
        plan: &PhysicalPlan,
    ) -> crate::Result<()> {
        let scope = RequestAuthScope::for_database(
            self.identity,
            self.state.auth_stores(),
            self.database_id,
        )?;
        let roles = &scope.auth().roles;
        let tenant = self.identity.tenant_id.as_u64();
        for collection in touched_collections(plan) {
            for column in &subquery.value_columns {
                if self
                    .state
                    .redaction
                    .has_rule_for_field(tenant, &collection, roles, column)
                {
                    return Err(crate::Error::RejectedAuthz {
                        tenant_id: self.identity.tenant_id,
                        resource: format!(
                            "column '{column}' on '{collection}', which CHECK constraint \
                             '{constraint}' reads, is redacted for this role"
                        ),
                    });
                }
            }
        }
        Ok(())
    }
}

/// The values of one subquery, each held once, within the byte bound.
struct DistinctValues<'a> {
    constraint: &'a str,
    seen: HashSet<Vec<u8>>,
    values: Vec<Value>,
    bytes: usize,
}

impl<'a> DistinctValues<'a> {
    fn new(constraint: &'a str) -> Self {
        Self {
            constraint,
            seen: HashSet::new(),
            values: Vec::new(),
            bytes: 0,
        }
    }

    fn add(&mut self, value: Value) -> crate::Result<()> {
        if matches!(value, Value::Array(_) | Value::Object(_)) {
            return Err(crate::Error::DataPlane(ErrorCode::Unsupported {
                detail: format!(
                    "the subquery of CHECK constraint '{}' selects an array or an object. Select \
                     a scalar column",
                    self.constraint
                ),
            }));
        }
        let encoded =
            zerompk::to_msgpack_vec(&value).map_err(|error| crate::Error::Serialization {
                format: "msgpack".into(),
                detail: format!("value of CHECK constraint '{}': {error}", self.constraint),
            })?;
        if self.seen.contains(&encoded) {
            return Ok(());
        }
        self.bytes += encoded.len();
        if self.bytes > MAX_CHECK_VALUES_BYTES {
            return Err(crate::Error::DataPlane(ErrorCode::ProgramLimitExceeded {
                detail: format!(
                    "the subquery of CHECK constraint '{}' selects more than {} MiB of distinct \
                     values. Narrow its WHERE clause",
                    self.constraint,
                    MAX_CHECK_VALUES_BYTES / (1024 * 1024)
                ),
            }));
        }
        self.seen.insert(encoded);
        self.values.push(value);
        Ok(())
    }
}

#[cfg(test)]
#[path = "facts_tests.rs"]
mod tests;
