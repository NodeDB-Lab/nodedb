// SPDX-License-Identifier: BUSL-1.1

//! DML dispatch and transaction control for the statement executor.

use super::super::transaction::{ProcedureTransactionCtx, RemoteWrite};
use super::StatementExecutor;
use super::route::StatementRoute;
use super::sql_literal_concat::fold_literal_string_concat;
use crate::control::planner::procedural::ast::SqlExpr;
use crate::control::planner::procedural::executor::bindings::RowBindings;
use crate::control::planner::procedural::executor::eval;
use crate::control::system_txn::{OpenSystemTxn, SystemTxnStatement};

/// Whether a body statement goes to the DDL router before the planner.
/// `INSERT` and `UPSERT` go to the planner: the router's object-literal and
/// `UPSERT INTO` forms fire the target's triggers again.
fn routes_through_ddl_router(sql: &str) -> bool {
    let head = crate::control::server::shared::request_runner::trim_leading_comments(sql);
    let starts_with = |word: &str| {
        head.get(..word.len())
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case(word))
    };
    !(starts_with("INSERT") || starts_with("UPSERT"))
}

impl<'a> StatementExecutor<'a> {
    // ── ASSIGN handling ─────────────────────────────────────────────────

    pub(super) async fn execute_assign(
        &self,
        target: &str,
        expr: &SqlExpr,
        bindings: &RowBindings,
    ) -> crate::Result<()> {
        let target_upper = target.to_uppercase();
        if let Some(field_name) = target_upper.strip_prefix("NEW.") {
            let effective = self.effective_bindings(bindings);
            let bound_expr = effective.substitute(&expr.sql);
            let value =
                eval::evaluate_to_value(self.state, self.database_id, self.tenant_id, &bound_expr)
                    .await?;
            let mut guard = self.new_mutations.lock().unwrap_or_else(|p| p.into_inner());
            guard.insert(field_name.to_lowercase(), value);
            return Ok(());
        }
        self.execute_local_assign(target, expr, bindings).await
    }

    // ── RETURN handling ─────────────────────────────────────────────────

    pub(super) async fn execute_return(
        &self,
        expr: &SqlExpr,
        bindings: &RowBindings,
    ) -> crate::Result<()> {
        let effective = self.effective_bindings(bindings);
        let bound_expr = effective.substitute(&expr.sql);
        let value =
            eval::evaluate_to_value(self.state, self.database_id, self.tenant_id, &bound_expr)
                .await?;
        let mut guard = self.out_values.lock().unwrap_or_else(|p| p.into_inner());
        guard.insert("__return".to_string(), value);
        Ok(())
    }

    // ── SQL dispatch ────────────────────────────────────────────────────

    pub(super) async fn execute_sql(&self, sql: &str, bindings: &RowBindings) -> crate::Result<()> {
        if let Some(plan) = super::local_vars::parse_select_into(sql)? {
            return self.execute_select_into(&plan, bindings).await;
        }
        let effective = self.effective_bindings(bindings);
        let bound_sql = fold_literal_string_concat(&effective.substitute(sql));
        if self.identity.is_internal_service() || self.body.is_some() {
            super::body_statements::require_body_statement(&bound_sql, self.tenant_id)?;
        }

        // A NodeDB SQL extension (`PUBLISH TO`) is checked now and sent only
        // after the transaction commits, so a rolled-back body publishes
        // nothing.
        if crate::control::sql_dispatch::is_sql_extension(&bound_sql) {
            if self.read_only {
                return Err(crate::Error::ReadOnlyTransaction {
                    statement: "PUBLISH".to_owned(),
                });
            }
            // A shipped block carries only the DML its origin routed here:
            // the origin publishes from its own commit.
            if matches!(self.body, Some(super::AtomicBody::CrossShardApply)) {
                return Err(crate::Error::BadRequest {
                    detail: "PUBLISH is not accepted in a cross-shard trigger write".into(),
                });
            }
            let publish = crate::control::sql_dispatch::prepare_publish(
                self.state,
                &self.identity_for_dispatch(),
                self.database_id,
                &bound_sql,
            )?;
            let mut guard = self.tx_ctx.lock().unwrap_or_else(|p| p.into_inner());
            return guard.buffer_publish(publish);
        }

        // DDL and the other router-owned statements run on the open
        // transaction's session, as in a client transaction: DDL buffers and
        // commits with the body's writes.
        if routes_through_ddl_router(bound_sql.as_str()) {
            let mut txn = self.txn.lock().await;
            let open = self.open_txn(&mut txn).await?;
            let txn_ctx = open.txn_ctx()?;
            if let Some(result) = crate::control::server::shared::ddl::dispatch(
                self.state,
                &self.identity,
                &bound_sql,
                self.database_id,
                &txn_ctx,
            )
            .await
            {
                return result.map(drop).map_err(crate::Error::from);
            }
        }

        // Plan with descriptor versions so admission occurs before this
        // internal path stages anything. Stored procedures are trusted
        // internal execution, so this deliberately does not add user
        // authorization beyond their existing semantics.
        //
        // Planning and lease admission run as ONE retried unit: the lease that
        // pins the planned descriptor version is acquired after the catalog
        // read, so a descriptor drain starting in between will otherwise fail
        // the whole procedure. Re-planning is pure, and admission fails closed
        // before granting anything, so an absorbed attempt reads nothing.
        // The statement plans and reads at its transaction's snapshot, taken
        // at the transaction's first statement. The commit validates the
        // body's reads at it.
        let snapshot = {
            let mut txn = self.txn.lock().await;
            let open = self.open_txn(&mut txn).await?;
            open.txn_ctx()?.txn_snapshot(self.state).await?
        };
        let read_txn = self.read_txn().await?;
        let ctx = crate::control::planner::context::QueryContext::for_state(self.state);
        ctx.set_txn_snapshot(snapshot);
        ctx.set_txn_id(read_txn);
        ctx.set_read_only_transaction(self.read_only);
        let super::plan_dml::PlannedDml {
            tasks,
            planned,
            lease_scope,
            sum_target_reads,
            identity,
            auth,
        } = self.plan_dml_tasks(&ctx, &bound_sql, read_txn).await?;
        // A lease this node lost ends the procedure with a retryable error
        // before the statement stages.
        lease_scope.check_not_revoked()?;

        // A statement led by another node ships whole and waits for the local
        // COMMIT. That node plans it again and derives every write it makes,
        // on every vShard, so the statement and its derived writes commit in
        // one transaction there, or not at all. Every other statement stages
        // into the open transaction now, so the next statement sees its
        // writes. A derived write on another shard stages on that shard's
        // leader, so placement reads the statement's own tasks only.
        match self.statement_route(tasks.get(..planned).unwrap_or(&tasks))? {
            StatementRoute::Remote { vshard_id, .. } => {
                let mut guard = self.tx_ctx.lock().unwrap_or_else(|p| p.into_inner());
                guard.buffer_remote(RemoteWrite {
                    target_vshard: vshard_id,
                    sql: bound_sql.to_string(),
                })
            }
            StatementRoute::Local => {
                self.stage_tasks(tasks, sum_target_reads, lease_scope, &identity, &auth)
                    .await
            }
        }
    }

    /// Stage `tasks` and record `reads` in the open transaction, beginning it
    /// when none is open.
    async fn stage_tasks(
        &self,
        tasks: Vec<nodedb_physical::physical_task::PhysicalTask>,
        reads: Vec<crate::control::server::shared::session::read_set::ReadSetEntry>,
        lease_scope: crate::control::lease::QueryLeaseScope,
        identity: &crate::control::security::identity::AuthenticatedIdentity,
        auth: &crate::control::security::auth_context::AuthContext,
    ) -> crate::Result<()> {
        let mut txn = self.txn.lock().await;
        let open = self.open_txn(&mut txn).await?;
        open.record_reads(reads)?;
        let statement = SystemTxnStatement {
            tasks,
            lease_scope: std::sync::Arc::new(lease_scope),
        };
        // Trigger body writes never refire triggers; stored procedures and
        // schedules route through the trigger-aware staging path.
        if self.event_source == crate::event::EventSource::Trigger {
            open.stage(statement).await.map_err(crate::Error::from)
        } else {
            open.stage_with_triggers(statement, identity, auth, self.cascade_depth)
                .await
                .map_err(crate::Error::from)
        }
    }

    /// The id of the transaction the next statement stages into: the open
    /// one, else the joined statement's. `None` when neither exists yet, so
    /// the transaction the statement opens has staged nothing.
    async fn read_txn(&self) -> crate::Result<Option<crate::types::TxnId>> {
        let txn = self.txn.lock().await;
        if let Some(open) = txn.as_ref() {
            let ctx = open.txn_ctx()?;
            return Ok(ctx.sessions.tx_id(ctx.session_id));
        }
        Ok(self
            .joined
            .and_then(|ctx| ctx.sessions.tx_id(ctx.session_id)))
    }

    /// The open transaction, begun now when none is open. A joined body
    /// joins its statement's transaction instead.
    pub(super) async fn open_txn<'g>(
        &self,
        txn: &'g mut Option<OpenSystemTxn<'a>>,
    ) -> crate::Result<&'g OpenSystemTxn<'a>> {
        if txn.is_none() {
            let open = match self.joined {
                Some(ctx) => {
                    OpenSystemTxn::join(
                        self.state,
                        self.identity.clone(),
                        ctx,
                        self.tenant_id,
                        self.event_source,
                    )
                    .await?
                }
                None => {
                    let mut open =
                        OpenSystemTxn::begin(self.state, self.identity.clone(), self.event_source)?;
                    if self.read_only
                        && let Ok(txn_ctx) = open.txn_ctx()
                    {
                        txn_ctx.sessions.set_transaction_access_mode(
                            txn_ctx.session_id,
                            nodedb_sql::txn_control::AccessMode::ReadOnly,
                        );
                    }
                    if let Some((key, target_vshard)) = self.commit_key() {
                        open.set_applied_key(key, target_vshard);
                    }
                    open
                }
            };
            *txn = Some(open);
        }
        txn.as_ref().ok_or(crate::Error::Internal {
            detail: "the procedural transaction did not open".into(),
        })
    }

    /// Return the procedural session's identity for use when dispatching SQL extensions.
    fn identity_for_dispatch(&self) -> crate::control::security::identity::AuthenticatedIdentity {
        self.identity.clone()
    }

    // ── Transaction control ─────────────────────────────────────────────

    pub(super) async fn execute_commit(&self) -> crate::Result<()> {
        self.refuse_in_atomic_body("COMMIT")?;
        self.flush_transaction_buffer().await
    }

    pub(super) async fn execute_rollback(&self) -> crate::Result<()> {
        self.refuse_in_atomic_body("ROLLBACK")?;
        self.discard_transaction_buffer().await;
        Ok(())
    }

    pub(super) async fn execute_savepoint(&self, name: &str) -> crate::Result<()> {
        let mut txn = self.txn.lock().await;
        self.open_txn(&mut txn)
            .await?
            .savepoint(self.tenant_id, name)
            .await?;
        self.with_tx_ctx(|ctx| {
            ctx.savepoint(name);
            Ok(())
        })
    }

    pub(super) async fn execute_rollback_to(&self, name: &str) -> crate::Result<()> {
        self.with_tx_ctx(|ctx| ctx.rollback_to(name))?;
        let txn = self.txn.lock().await;
        match txn.as_ref() {
            Some(open) => open.rollback_to(self.tenant_id, name).await,
            None => Err(nodedb_types::NodeDbError::unknown_savepoint(name).into()),
        }
    }

    pub(super) async fn execute_release_savepoint(&self, name: &str) -> crate::Result<()> {
        self.with_tx_ctx(|ctx| ctx.release_savepoint(name))?;
        let txn = self.txn.lock().await;
        match txn.as_ref() {
            Some(open) => open.release(name),
            None => Err(nodedb_types::NodeDbError::unknown_savepoint(name).into()),
        }
    }

    /// A server-run body commits once, at its end, so it refuses statements
    /// that end its transaction early. A procedure called inside a transaction
    /// block refuses them too: the block owns the transaction.
    fn refuse_in_atomic_body(&self, statement: &str) -> crate::Result<()> {
        match self.body {
            Some(ref body) => Err(body.refuse_transaction_control(statement)),
            None if self.joined.is_some() => Err(crate::Error::NotInTransactionBlock {
                statement: format!("{statement} in a procedure body"),
            }),
            None => Ok(()),
        }
    }

    fn with_tx_ctx(
        &self,
        f: impl FnOnce(&mut ProcedureTransactionCtx) -> crate::Result<()>,
    ) -> crate::Result<()> {
        let mut guard = self.tx_ctx.lock().unwrap_or_else(|p| p.into_inner());
        f(&mut guard)
    }

    /// Roll back the open transaction and drop its held effects.
    pub(super) async fn discard_transaction_buffer(&self) {
        {
            let mut guard = self.tx_ctx.lock().unwrap_or_else(|p| p.into_inner());
            guard.rollback();
        }
        let open = self.txn.lock().await.take();
        if let Some(open) = open {
            open.rollback().await;
        }
    }

    /// Commit the open transaction: every staged and buffered write lands in
    /// one redo record that installs all of them or none. Restart replay
    /// installs that same record. Each statement's descriptor leases stay on
    /// the tasks it buffered until COMMIT has checked them.
    ///
    /// Held publishes commit in a redo record: a joined body's in its
    /// statement's, every other body's in this one, so a publish and its
    /// transaction commit together. Held cross-node writes are queued once
    /// the commit succeeds, and a queueing error leaves a durable retry
    /// record. All of them drop with the commit when it fails.
    pub(super) async fn flush_transaction_buffer(&self) -> crate::Result<()> {
        let mut effects = {
            let mut guard = self.tx_ctx.lock().unwrap_or_else(|p| p.into_inner());
            guard.take_effects()
        };
        if let Some(ctx) = self.joined {
            let open = self.txn.lock().await.take();
            if let Some(open) = open {
                open.commit().await.map_err(crate::Error::from)?;
            }
            return self.defer_to_statement(ctx, effects);
        }
        // The body's messages and its cross-node requests commit in its redo
        // record, with its writes.
        let mut publishes = self.redo_publishes(std::mem::take(&mut effects.publishes));
        publishes.extend(self.outbox_messages(std::mem::take(&mut effects.remote))?);
        if !publishes.is_empty() {
            let mut txn = self.txn.lock().await;
            self.open_txn(&mut txn).await?.hold_publishes(publishes)?;
        }
        let open = self.txn.lock().await.take();
        if let Some(open) = open {
            open.commit().await.map_err(crate::Error::from)?;
        }
        Ok(())
    }
}

/// A trigger body's local writes on a one-node cluster: staging, rollback,
/// transaction control, and committed publishes. The cluster applies its
/// Raft entries through a fake Data-Plane core, so tests observe what is
/// staged, WAL-appended and queued at each statement.
///
/// The cross-node half of origination runs on the multi-node cluster harness
/// (`trigger_cross_shard_origination` and `trigger_body_atomic_cross_node`
/// in the cluster test suite), where a real remote node exists. The
/// send/receive path (dispatcher retry/DLQ, dedup, wire serialization,
/// receiver apply) is covered by `nodedb/tests/inproc/cases/event_cross_shard.rs`
/// and the `event::cross_shard` unit tests. Read-your-own-writes against a
/// real Data Plane is covered by `nodedb/tests/wire/cases/procedural_txn_visibility.rs`.
#[cfg(test)]
#[path = "dispatch_tests.rs"]
mod origination_tests;
