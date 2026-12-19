// SPDX-License-Identifier: BUSL-1.1

//! Request routing: maps a decoded [`NativeRequest`](nodedb_types::protocol::NativeRequest)
//! to the appropriate handler by opcode.

use nodedb_types::protocol::opcodes::ResponseStatus;
use nodedb_types::protocol::{AuthMethod, NativeResponse, OpCode, RequestFields, TextFields};

use super::NativeSession;
use super::dispatch::{self, DispatchCtx};
use super::request_auth::resolve_frame_request_auth;
use crate::config::auth::AuthMode;
use crate::control::security::auth_context::generate_session_id;
use crate::control::server::native::sqlstate_code::sqlstate_error;
use crate::control::server::shared::session::TransactionState;
use nodedb_sql::txn_control::TxnModes;

impl NativeSession {
    /// Route a decoded request to the appropriate handler.
    ///
    /// Returns a [`SqlOutcome`](dispatch::SqlOutcome): every op produces a materialized
    /// `SqlOutcome::Response` except an eligible streamable SELECT on the
    /// `Sql`/`Ddl` path, which yields `SqlOutcome::Stream` for the run loop to
    /// emit as multiple frames.
    pub(super) async fn handle_request(
        &mut self,
        req: nodedb_types::protocol::NativeRequest,
    ) -> dispatch::SqlOutcome {
        use dispatch::SqlOutcome;
        let seq = req.seq;
        let op = req.op;

        // Pin this request's deadline before any work is planned or dispatched,
        // the same way the pgwire statement entry points do. The native session
        // store is keyed by peer address, and `SET statement_timeout` on this
        // protocol writes into it, so the budget resolves identically. The
        // guard restores the previous value on every exit path.
        let _statement_scope = crate::control::server::shared::session::deadline::enter(
            self.sessions.statement_timeout(self.peer_addr),
            self.state.tuning.network.default_deadline_secs,
        );
        let _read_scope = crate::control::server::shared::session::read_scope::enter(
            &self.sessions,
            self.peer_addr.into(),
        );

        // Auth handling.
        if op == OpCode::Auth {
            return SqlOutcome::Response(Box::new(self.handle_auth(seq, &req.fields).await));
        }

        // Ping requires no auth.
        if op == OpCode::Ping {
            return SqlOutcome::Response(Box::new(dispatch::handle_ping(seq)));
        }

        // Status requires no auth — returns current startup phase.
        if op == OpCode::Status {
            // A permanently wedged metadata applier happens after a clean boot,
            // so the startup gate still reads Ok. Report Failed anyway — both
            // status surfaces must agree that this node cannot serve.
            // A halted sequencer is the same shape of after-boot degradation as
            // a wedged applier: the node still serves, but a whole class of
            // writes no longer completes. Both surfaces must say so. A halted
            // Calvin scheduler is the same shape, scoped to one vShard.
            // A stalled Data Plane core is a third after-boot degradation with
            // the same consequence: the gate reads Ok while work sent to that
            // core never completes. One atomic load, so it stays on this path.
            // A fail-stopped core refuses its work outright, with the same
            // consequence. A fail-stopped group disk takes out this node's
            // replica of the group.
            let native_status = if self.state.metadata_apply_wedge.is_wedged()
                || self.state.sequencer_halt.is_halted()
                || self.state.sequencer_halt.apply_halt().is_halted()
                || self.state.core_stall.is_stalled()
                || self
                    .state
                    .raft_disk_halts
                    .get()
                    .is_some_and(|halts| halts.is_halted())
                || self
                    .state
                    .system_metrics
                    .as_ref()
                    .is_some_and(|metrics| metrics.core_fail_stops.is_stopped())
            {
                crate::control::startup::health::NativeStatus::Failed
            } else {
                let health = crate::control::startup::health::observe(&self.state.startup);
                crate::control::startup::health::to_native_status(&health)
            };
            return SqlOutcome::Response(Box::new(NativeResponse::status_row(
                seq,
                native_status.to_string(),
            )));
        }

        // All other ops require authentication.
        if self.identity.is_none() {
            if self.auth_mode == AuthMode::Trust {
                let Some(trust_id) =
                    super::super::super::session_auth::configured_trust_identity(&self.state)
                else {
                    return SqlOutcome::Response(Box::new(sqlstate_error(
                        seq,
                        "28000",
                        "configured trust identity is unavailable",
                    )));
                };

                // Auto-authenticate through the normal Auth path so trust-mode
                // requests receive the same database selection, authorization,
                // admission permits, session binding, and AuthContext as an
                // explicit Auth frame. The successful internal response is not
                // sent: this request receives only its own operation response.
                let auth_fields = RequestFields::Text(TextFields {
                    auth: Some(AuthMethod::Trust {
                        username: trust_id.username,
                    }),
                    ..Default::default()
                });
                let auth_response = self.handle_auth(seq, &auth_fields).await;
                if !matches!(
                    auth_response.status,
                    nodedb_types::protocol::opcodes::ResponseStatus::Ok
                ) {
                    return SqlOutcome::Response(Box::new(auth_response));
                }
            } else {
                return SqlOutcome::Response(Box::new(sqlstate_error(
                    seq,
                    "28000",
                    "not authenticated. Send Auth request first.",
                )));
            }
        }

        // A killed session stops here, and a credential change reaches this
        // request's identity. The run loop closes the connection after a kill.
        if let (Some(binding), Some(identity)) = (self.binding.as_mut(), self.identity.as_mut())
            && let Err(e) = binding.refresh(&self.state, identity)
        {
            return SqlOutcome::Response(Box::new(dispatch::error_to_native(seq, &e)));
        }

        let identity = match self.identity.as_ref() {
            Some(id) => id,
            None => {
                return SqlOutcome::Response(Box::new(sqlstate_error(
                    seq,
                    "28000",
                    "not authenticated",
                )));
            }
        };

        // The identity resolved above is server-issued (tenant, roles,
        // superuser) — it is never re-derived from the token. `verified_jwt`,
        // in contrast, is the raw claim payload of an
        // OIDC bearer token, retained only to re-derive claim-driven
        // `$auth.*` enrichment on every request. `exp` on those claims was
        // checked exactly once, at the Auth frame that established the
        // session; a long-lived connection can otherwise keep re-applying a
        // token whose lifetime is over. Re-check it here, immediately
        // before the claims are consumed to build this request's scope, and
        // fail closed rather than silently downgrading to an identity-only
        // context (which would change query results / RLS grants with no
        // signal to the caller that their token expired).
        if let Some(verified) = self.verified_jwt.as_ref()
            && let Err(e) = crate::control::server::session_auth::check_verified_jwt_active(
                &self.state,
                verified,
            )
        {
            if let Some(binding) = self.binding.as_ref() {
                let reason = if matches!(e, crate::Error::SessionTokenRevoked) {
                    crate::control::security::sessions::KillReason::TokenRevoked
                } else {
                    crate::control::security::sessions::KillReason::TokenExpired
                };
                self.state
                    .session_registry
                    .kill_session_by_id(binding.session_id(), reason);
            }
            return SqlOutcome::Response(Box::new(dispatch::error_to_native(seq, &e)));
        }

        let fields = match &req.fields {
            RequestFields::Text(f) => f,
            _ => {
                return SqlOutcome::Response(Box::new(sqlstate_error(
                    seq,
                    "0A000",
                    "unsupported request field format for this server version",
                )));
            }
        };

        let current_database = self
            .sessions
            .get_current_database(self.peer_addr)
            .unwrap_or(crate::types::DatabaseId::DEFAULT);
        let prev_txn_state = self.sessions.transaction_state(self.peer_addr);
        let is_txn_control = matches!(op, OpCode::Begin | OpCode::Commit | OpCode::Rollback);

        // Per-request `FID_REQUEST_AUTH = 99`: verify and construct an ephemeral
        // `(AuthenticatedIdentity, VerifiedJwtClaims)` for THIS frame only,
        // never mutating `self.identity` or `self.verified_jwt` on the session.
        let request_auth_override = match fields.request_auth.as_deref() {
            Some(token) => {
                match resolve_frame_request_auth(
                    &self.state,
                    identity,
                    current_database,
                    seq,
                    token,
                )
                .await
                {
                    Ok(resolved) => Some(resolved),
                    Err(resp) => {
                        if prev_txn_state == TransactionState::InBlock {
                            self.sessions.fail_transaction(self.peer_addr);
                        }
                        return SqlOutcome::Response(resp);
                    }
                }
            }
            None => None,
        };

        let (effective_identity, effective_verified_jwt, session_id) = match &request_auth_override
        {
            Some((ephemeral_identity, ephemeral_verified, ephemeral_sid)) => (
                ephemeral_identity,
                Some(ephemeral_verified),
                ephemeral_sid.clone(),
            ),
            None => {
                let sid = match &self.auth_context {
                    Some(ctx) => ctx.session_id.clone(),
                    None => match generate_session_id() {
                        Ok(session_id) => session_id,
                        Err(e) => {
                            return SqlOutcome::Response(Box::new(dispatch::error_to_native(
                                seq, &e,
                            )));
                        }
                    },
                };
                (identity, self.verified_jwt.as_ref(), sid)
            }
        };

        let frame_owner = (
            effective_identity.tenant_id,
            effective_identity.user_id,
            effective_identity.username.clone(),
        );
        // An active transaction block is bound to the identity that opened it.
        // Reject mid-transaction identity switches (including committing a
        // per-request-authenticated transaction under the pool's base identity).
        if prev_txn_state == TransactionState::InBlock
            && let Some(owner) = self.active_txn_owner.as_ref()
            && *owner != frame_owner
            && op != OpCode::Rollback
        {
            self.sessions.fail_transaction(self.peer_addr);
            return SqlOutcome::Response(Box::new(sqlstate_error(
                seq,
                "28000",
                "transaction identity mismatch: cannot change request_auth inside an active transaction",
            )));
        }

        // Build the single request-scoped auth contract for this request:
        // resolves `database_id` once (bound to the database selected for
        // this request, including a later `USE DATABASE`) and stamps it into
        // both the scalar consumed by dispatch and `$auth.database_id` in
        // lockstep, then runs scope-grant enrichment so
        // `$auth.scope_status('...')` resolves for every native opcode —
        // not just the SQL path. Preserving the session's established
        // `session_id` (rather than letting the builder generate a fresh
        // one) keeps `$auth.session_id` stable across requests on this
        // connection when no per-request assertion is supplied.
        let peer_addr = self.peer_addr.to_string();
        let request_scope =
            match crate::control::security::request_scope::RequestAuthScope::builder(
                effective_identity,
                self.state.auth_stores(),
            )
            .with_session_database(Some(current_database))
            .with_session_id(session_id)
            .with_optional_verified_jwt(effective_verified_jwt)
            .build_for_client(&peer_addr)
            {
                Ok(request_scope) => request_scope,
                Err(e) => {
                    if !is_txn_control && prev_txn_state == TransactionState::InBlock {
                        self.sessions.fail_transaction(self.peer_addr);
                    }
                    return SqlOutcome::Response(Box::new(dispatch::error_to_native(seq, &e)));
                }
            };

        // Request-admission gate: internal-service exemption, blacklist,
        // account status, then rate limit — run once per request, before any
        // planning/catalog work or dispatch, so load is shed before it is
        // spent. One call here covers every opcode reached below (Auth,
        // Ping, and Status already returned above and never reach this
        // point).
        let operation = dispatch::admission_operation(op);
        if let Err(e) = crate::control::server::session_auth::check_request_admission(
            &self.state,
            &request_scope,
            operation,
        ) {
            if !is_txn_control && prev_txn_state == TransactionState::InBlock {
                self.sessions.fail_transaction(self.peer_addr);
            }
            return SqlOutcome::Response(Box::new(dispatch::error_to_native(seq, &e)));
        }

        let ctx = DispatchCtx {
            state: &self.state,
            identity: effective_identity,
            scope: request_scope.into_resolved_scope(),
            query_ctx: &self.query_ctx,
            sessions: &self.sessions,
            peer_addr: &self.peer_addr,
        };

        // SQL / DDL is the only path that can stream — handle it before the
        // materialized `match op` below so its `SqlOutcome` flows up unchanged.
        if matches!(op, OpCode::Sql | OpCode::Ddl) {
            let sql = match &fields.sql {
                Some(s) => s.as_str(),
                None => {
                    if prev_txn_state == TransactionState::InBlock {
                        self.sessions.fail_transaction(self.peer_addr);
                    }
                    return SqlOutcome::Response(Box::new(sqlstate_error(
                        seq,
                        "42601",
                        "missing 'sql' field",
                    )));
                }
            };
            let outcome =
                dispatch::handle_sql_streaming(&ctx, seq, sql, fields.sql_params.as_deref()).await;
            self.sync_active_txn_owner(prev_txn_state, frame_owner);
            return outcome;
        }

        // An aborted block admits only transaction control, as on pgwire.
        // Any other opcode that errors inside a block aborts the block, the
        // rule pgwire applies to every extended-query message.
        if !is_txn_control && prev_txn_state == TransactionState::Failed {
            return SqlOutcome::Response(Box::new(dispatch::aborted_block_error(seq)));
        }

        let outcome = route_opcode(ctx, seq, op, fields).await;
        if !is_txn_control
            && let SqlOutcome::Response(response) = &outcome
            && response.status == ResponseStatus::Error
        {
            self.sessions.fail_transaction(self.peer_addr);
        }
        self.sync_active_txn_owner(prev_txn_state, frame_owner);
        outcome
    }

    fn sync_active_txn_owner(
        &mut self,
        prev_txn_state: TransactionState,
        frame_owner: (crate::types::TenantId, u64, String),
    ) {
        let next_txn_state = self.sessions.transaction_state(self.peer_addr);
        if next_txn_state == TransactionState::Idle {
            self.active_txn_owner = None;
        } else if prev_txn_state == TransactionState::Idle
            && next_txn_state == TransactionState::InBlock
        {
            self.active_txn_owner = Some(frame_owner);
        }
    }
}

/// Run one opcode other than Auth, Ping, Status, Sql and Ddl.
async fn route_opcode(
    ctx: DispatchCtx<'_>,
    seq: u64,
    op: OpCode,
    fields: &TextFields,
) -> dispatch::SqlOutcome {
    use dispatch::SqlOutcome;
    let response = match op {
        // SQL handled above (streaming-capable).
        OpCode::Sql | OpCode::Ddl => unreachable!("SQL/DDL handled before this match"),

        // Session parameters.
        OpCode::Set => {
            let key = match &fields.key {
                Some(k) => k.as_str(),
                None => {
                    // Also support SET via sql field: "SET key = value"
                    if let Some(sql) = &fields.sql {
                        return SqlOutcome::Response(Box::new(
                            dispatch::handle_sql(&ctx, seq, sql, None).await,
                        ));
                    }
                    return SqlOutcome::Response(Box::new(sqlstate_error(
                        seq,
                        "42601",
                        "missing 'key' field",
                    )));
                }
            };
            let value = fields.value.as_deref().unwrap_or("");
            dispatch::handle_set(&ctx, seq, key, value)
        }
        OpCode::Show => {
            let key = match &fields.key {
                Some(k) => k.as_str(),
                None => {
                    if let Some(sql) = &fields.sql {
                        return SqlOutcome::Response(Box::new(
                            dispatch::handle_sql(&ctx, seq, sql, None).await,
                        ));
                    }
                    return SqlOutcome::Response(Box::new(sqlstate_error(
                        seq,
                        "42601",
                        "missing 'key' field",
                    )));
                }
            };
            dispatch::handle_show(&ctx, seq, key)
        }
        OpCode::Reset => {
            let key = match &fields.key {
                Some(k) => k.as_str(),
                None => {
                    return SqlOutcome::Response(Box::new(sqlstate_error(
                        seq,
                        "42601",
                        "missing 'key' field",
                    )));
                }
            };
            dispatch::handle_reset(&ctx, seq, key)
        }

        // Transaction control.
        OpCode::Begin => dispatch::handle_begin(&ctx, seq, &TxnModes::default()),
        OpCode::Commit => dispatch::handle_commit(&ctx, seq).await,
        OpCode::Rollback => dispatch::handle_rollback(&ctx, seq).await,

        // Explain.
        OpCode::Explain => {
            let sql = match &fields.sql {
                Some(s) => s.as_str(),
                None => {
                    return SqlOutcome::Response(Box::new(sqlstate_error(
                        seq,
                        "42601",
                        "missing 'sql' field",
                    )));
                }
            };
            dispatch::handle_sql(&ctx, seq, &format!("EXPLAIN {sql}"), None).await
        }

        // Sorted-index reads name only an index: gated on its owning
        // collection and run in the caller's transaction, like the SQL
        // sorted-index functions.
        OpCode::KvSortedIndexRank
        | OpCode::KvSortedIndexTopK
        | OpCode::KvSortedIndexRange
        | OpCode::KvSortedIndexCount
        | OpCode::KvSortedIndexScore => {
            dispatch::handle_sorted_read_op(&ctx, seq, op, fields).await
        }

        // Index DDL runs as the SQL statement it names, so it reaches the
        // catalog and the transaction's DDL buffer.
        OpCode::KvRegisterSortedIndex
        | OpCode::KvDropSortedIndex
        | OpCode::VectorSetParams
        | OpCode::DocumentDropIndex
        | OpCode::DocumentRegister
        | OpCode::KvRegisterIndex
        | OpCode::KvDropIndex => dispatch::handle_index_ddl_op(&ctx, seq, op, fields).await,

        // Direct Data Plane operations.
        OpCode::PointGet
        | OpCode::PointGetVersioned
        | OpCode::PointGetAsOf
        | OpCode::PointPut
        | OpCode::PointPutIfVersion
        | OpCode::PointDelete
        | OpCode::KvGet
        | OpCode::KvPut
        | OpCode::KvDel
        | OpCode::VectorSearch
        | OpCode::RangeScan
        | OpCode::CrdtRead
        | OpCode::CrdtApply
        | OpCode::GraphRagFusion
        | OpCode::AlterCollectionPolicy
        | OpCode::GraphHop
        | OpCode::GraphNeighbors
        | OpCode::GraphPath
        | OpCode::GraphSubgraph
        | OpCode::EdgePut
        | OpCode::EdgeDelete
        | OpCode::TextSearch
        | OpCode::HybridSearch
        | OpCode::SpatialScan
        | OpCode::TimeseriesScan
        | OpCode::TimeseriesIngest
        | OpCode::KvScan
        | OpCode::KvExpire
        | OpCode::KvPersist
        | OpCode::KvGetTtl
        | OpCode::KvBatchGet
        | OpCode::KvBatchPut
        | OpCode::KvFieldGet
        | OpCode::KvFieldSet
        | OpCode::DocumentUpdate
        | OpCode::DocumentScan
        | OpCode::DocumentUpsert
        | OpCode::DocumentBulkUpdate
        | OpCode::DocumentBulkDelete
        | OpCode::VectorInsert
        | OpCode::VectorMultiSearch
        | OpCode::VectorDelete
        | OpCode::GraphAlgo
        | OpCode::ColumnarScan
        | OpCode::ColumnarInsert
        | OpCode::RecursiveScan
        | OpCode::DocumentTruncate
        | OpCode::DocumentEstimateCount
        | OpCode::DocumentInsertSelect
        | OpCode::KvTruncate
        | OpCode::KvIncr
        | OpCode::KvIncrFloat
        | OpCode::KvCas
        | OpCode::KvGetSet
        | OpCode::CrdtListInsert
        | OpCode::CrdtListDelete
        | OpCode::CrdtListMove => dispatch::handle_direct_op(&ctx, seq, op, fields).await,

        // MATCH: dedicated path that unwraps the DP `{rows, frontier}`
        // envelope into the bare rows array the native row decoder expects.
        OpCode::GraphMatch => dispatch::handle_graph_match(&ctx, seq, fields).await,

        // Batch ops: direct Data Plane dispatch.
        OpCode::VectorBatchInsert | OpCode::DocumentBatchInsert => {
            dispatch::handle_direct_op(&ctx, seq, op, fields).await
        }

        // Array bulk load: the shared array bulk-load core.
        OpCode::ArrayPutBatch => dispatch::handle_array_put_batch(&ctx, seq, fields).await,

        // Edge batches: the edge-list handlers `GRAPH INSERT EDGE` and
        // `GRAPH DELETE EDGE` run.
        OpCode::EdgePutBatch => dispatch::handle_edge_put_batch(&ctx, seq, fields).await,
        OpCode::EdgeDeleteBatch => dispatch::handle_edge_delete_batch(&ctx, seq, fields).await,

        // Copy from file.
        OpCode::CopyFrom => {
            let sql = match &fields.sql {
                Some(s) => s.as_str(),
                None => {
                    return SqlOutcome::Response(Box::new(sqlstate_error(
                        seq,
                        "42601",
                        "missing 'sql' field",
                    )));
                }
            };
            dispatch::handle_sql(&ctx, seq, sql, None).await
        }

        // Auth/Ping/Status handled above.
        OpCode::Auth | OpCode::Ping | OpCode::Status => unreachable!(),
        // OpCode is #[non_exhaustive]; future opcodes that reach this
        // handler before session.rs is updated return a typed error.
        _ => sqlstate_error(seq, "0A000", "opcode not supported by this server version"),
    };

    SqlOutcome::Response(Box::new(response))
}

#[cfg(test)]
#[path = "request_tests.rs"]
mod tests;
