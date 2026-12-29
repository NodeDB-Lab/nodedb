// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral MATCH pattern query handler — parses Cypher-style MATCH
//! syntax, compiles to PhysicalPlan::GraphMatch, and dispatches to Data Plane.
//!
//! The handler builds [`DdlResult`](super::super::result::DdlResult) directly
//! and carries no pgwire types. It is dispatched from the neutral router's typed
//! `GraphStmt::MatchQuery` arm with the statement's body (its `AS OF`
//! clauses already split off) and compiles it with the graph pattern
//! compiler to build the physical plan.

use nodedb_types::Value;

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::graph_dispatch;
use crate::control::server::response_shape::types::{ShapedRow, ShapedRows};
use crate::control::state::SharedState;
use crate::types::{DatabaseId, TraceId};
use nodedb_physical::physical_plan::GraphOp;

use super::super::result::{DdlError, DdlResult};
use super::refuse_gate::RefusingReadGate;

/// Names the MATCH shape in the refusal a read policy raises: a pattern match
/// returns variable bindings over topology, with no row for a filter to apply
/// to — and its own `WHERE` can probe a hidden row's fields one predicate at a
/// time.
const MATCH_WHAT: &str = "a pattern match, which returns bindings over graph topology";

/// Returned when a MATCH cannot be fully resolved within its expansion
/// budget — either the cross-shard hop rounds or the variable-length paging
/// rounds were exhausted with work still pending, or a single-node
/// variable-length expansion hit its hard cap with no coordinator to drain it.
/// The result set will be INCOMPLETE, so it is surfaced as a fail-closed error
/// (SQLSTATE 54001, `program_limit_exceeded`) rather than silently returning a
/// truncated result the client cannot distinguish from a complete one.
pub(crate) const MATCH_INCOMPLETE_MESSAGE: &str = "MATCH result incomplete: the pattern exceeded the expansion budget; \
     narrow the pattern or its variable-length `*min..max` bound";

/// The result column names of a MATCH query: the `RETURN` list under its
/// aliases, or every bound node variable when the query names none. The
/// extended-protocol Describe reads the same list, so a prepared MATCH
/// announces the columns it later returns.
pub(crate) fn match_column_names(
    query: &crate::engine::graph::pattern::ast::MatchQuery,
) -> Vec<String> {
    if query.return_columns.is_empty() {
        return query.bound_node_names();
    }
    query
        .return_columns
        .iter()
        .map(|c| c.alias.clone().unwrap_or_else(|| c.expr.clone()))
        .collect()
}

/// Handle a MATCH query.
///
/// Parses the Cypher-style MATCH syntax, serializes the MatchQuery AST,
/// constructs PhysicalPlan::GraphMatch, and broadcasts to all Data Plane cores.
/// `temporal` (`AS OF SYSTEM TIME` / `AS OF VALID TIME`) pins the cut every
/// core and every cross-shard round reads.
pub async fn match_query(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    body: &str,
    temporal: &nodedb_sql::temporal::TemporalScope,
    read: graph_dispatch::GraphRead,
) -> Result<Vec<DdlResult>, DdlError> {
    // Parse the MATCH query.
    let query = crate::engine::graph::pattern::compiler::parse(body).map_err(|e| match e {
        crate::Error::FeatureNotSupported { .. } => DdlError::from_error(&e),
        other => DdlError::new("42601", format!("MATCH parse error: {other}")),
    })?;

    // Both dispatch shapes below reach the Data Plane without a single plan for
    // the planner's authorization and RLS passes to inspect, so both are
    // resolved here, on the pattern's own scope.
    //
    // A pattern scoped with `IN '<collection>'` asks the narrow question about
    // that collection. An unscoped pattern can walk any collection the tenant
    // holds, so the set it can touch is the set it must be granted: every
    // active collection of the database, failing closed on the first denial.
    // Requiring an explicit `IN` instead will refuse the unscoped form for
    // every caller, including one already granted everything the pattern can
    // reach; this keeps that caller's behavior and refuses
    // only the caller who will otherwise walk a collection it cannot read.
    // The RLS half mirrors it: the narrow question when the pattern names a
    // collection, the tenant-wide one when it names none.
    let gate = RefusingReadGate::for_request(state, identity, database_id)?;
    match query.collection.as_deref() {
        Some(collection) => gate.gate_collection(collection, MATCH_WHAT)?,
        None => {
            gate.authorize_every_collection()?;
            gate.refuse_if_any_read_policy(MATCH_WHAT)?;
        }
    }

    // If the query targets a named collection via `IN '<collection>'`, gate
    // on catalog `is_active` (see `graph_ops::support::ensure_edge_collection_readable`):
    // a collection with no catalog row reads as an edge collection, since edge
    // writes create it implicitly. A plain
    // `DROP COLLECTION` (no PURGE) only flips `is_active=false` in the
    // catalog and does not reclaim edges/CSR, so reads must independently
    // hide it until UNDROP or a hard purge. This mirrors base-engine
    // `SELECT ... FROM c` behavior on a soft-dropped collection
    // (not-found/deactivated).
    if let Some(ref name) = query.collection {
        super::graph_ops::support::ensure_edge_collection_readable(
            state,
            database_id,
            identity.tenant_id.as_u64(),
            name,
        )?;
    }

    // Enforce the tenant's max_graph_depth quota.  Reject if any edge in the
    // pattern exceeds the cap.  Unbounded [*] (max_hops == usize::MAX) is
    // rejected when the tenant has any finite cap.
    {
        let tenants = match state.tenants.lock() {
            Ok(t) => t,
            Err(p) => p.into_inner(),
        };
        let limit = tenants.quota(identity.tenant_id).max_graph_depth;
        if limit > 0 {
            for clause in &query.clauses {
                for chain in &clause.patterns {
                    for triple in &chain.triples {
                        let hops = triple.edge.max_hops;
                        if hops > limit as usize {
                            return Err(DdlError::new(
                                "42P17",
                                format!(
                                    "MATCH traversal depth {hops} exceeds tenant quota \
                                     max_graph_depth={limit}"
                                ),
                            ));
                        }
                    }
                }
            }
        }
    }

    let column_names = match_column_names(&query);

    // Serialize the MatchQuery for SPSC transport.
    let query_bytes = zerompk::to_msgpack_vec(&query)
        .map_err(|e| DdlError::internal(format!("serialize match query: {e}")))?;

    let tenant_id = identity.tenant_id;
    let history = graph_dispatch::GraphHistory {
        database_id,
        tenant_id,
        collection: None,
    };
    let scope = graph_dispatch::graph_read_scope(state, temporal, history)
        .await
        .map_err(|e| DdlError::from_error(&e))?;
    let txn_id = read.txn_id;
    let read = graph_dispatch::GraphRead { scope, ..read };

    // A MATCH returns graph topology — node bindings and edge labels — which
    // the result-path column-redaction hook has no stored columns to rewrite.
    // Both dispatch shapes below send the same query bytes, so the refusal is
    // applied here, once, before either runs. `query.collection` is already
    // parsed, so the scoped check is used directly rather than re-decoding
    // `query_bytes` back into a `MatchQuery` only to read it again. The gate's
    // own scope is reused so the redaction refusal, the RBAC check, and the RLS
    // refusal all resolve against the same principal.
    crate::control::planner::redaction_refusal::refuse_unredactable_graph_match_scoped(
        query.collection.as_deref(),
        tenant_id,
        database_id,
        gate.auth(),
        &state.redaction,
    )
    .map_err(|e| DdlError::new("42501", e.to_string()))?;

    // Single-node mode: keep the direct path byte-identical — broadcast the `Match`
    // plan with `cluster_mode = false` to all local cores. The Data Plane emits
    // no frontier, so the unwrapped rows payload is exactly the prior bare-array
    // gather. No cross-shard orchestration is needed (and there is no routing
    // table to consult).
    if state.cluster_routing.is_none() {
        let plan = crate::bridge::envelope::PhysicalPlan::Graph(GraphOp::Match {
            query: query_bytes,
            frontier_bitmap: None,
            cluster_mode: false,
            scope,
        });
        return match graph_dispatch::broadcast_match_to_all_cores(
            state,
            tenant_id,
            database_id,
            plan,
            TraceId::ZERO,
            read,
        )
        .await
        {
            Ok(outcome) => {
                // Single-node frontier is always empty (cluster_mode=false). A
                // variable-length expansion can still hit its hard cap on a
                // single node (no coordinator to drive resume), so a partial
                // result is surfaced fail-closed rather than silently truncated.
                let _frontier = outcome.frontier;
                if outcome.partial {
                    Err(DdlError::new("54001", MATCH_INCOMPLETE_MESSAGE))
                } else {
                    match_payload_to_rows(
                        state,
                        identity,
                        database_id,
                        &query,
                        &outcome.rows_payload,
                        &column_names,
                        graph_dispatch::DocCut::of_temporal(temporal),
                        txn_id,
                    )
                    .await
                }
            }
            Err(e) => Err(DdlError::from_error(&e)),
        };
    }

    // Cluster mode: scatter-all to local + every remote owner, then drive the
    // continuation round loop across shard boundaries. `scatter_match` returns
    // the deduped rows in the same bare-array shape and a `partial` flag set on
    // truncation / round exhaustion. The active `txn_id` is threaded onto every
    // LOCAL scatter/resume leg so this node's cores merge the transaction's
    // staged edge overlay (read-your-own-writes); remote legs read committed CSR
    // (multi-node overlay forwarding is a separate unit).
    let deadline_ms =
        crate::control::server::shared::session::StatementDeadline::of_statement(state)
            .hop_budget_ms();
    match graph_dispatch::scatter_match(
        state,
        tenant_id,
        database_id,
        query_bytes,
        deadline_ms,
        read,
    )
    .await
    {
        Ok(outcome) => {
            // A `partial` result means the cross-shard hop rounds or the
            // variable-length resume paging budget were exhausted with work
            // still pending: the result set is INCOMPLETE. Surface it
            // fail-closed so a client never mistakes it for a complete result.
            if outcome.partial {
                Err(DdlError::new("54001", MATCH_INCOMPLETE_MESSAGE))
            } else {
                match_payload_to_rows(
                    state,
                    identity,
                    database_id,
                    &query,
                    &outcome.rows_payload,
                    &column_names,
                    graph_dispatch::DocCut::of_temporal(temporal),
                    txn_id,
                )
                .await
            }
        }
        Err(e) => Err(DdlError::from_error(&e)),
    }
}

/// Convert a MATCH result payload to a protocol-neutral multi-row result.
///
/// The payload is the native row transport: the rows every core and shard
/// returned, each a tagged object. The merged rows take the query's DISTINCT,
/// ORDER BY, OFFSET and LIMIT here, once. A query that reads node properties
/// first has the documents of its nodes fetched, and its property predicates,
/// ORDER BY keys and projection run on them (`finish_match_rows_with_docs`).
/// Each cell keeps its exact type, so a native client reads a Decimal as a
/// Decimal, and pgwire and HTTP render it at their own boundary. A column a
/// row lacks, and a variable bound to nothing, is SQL NULL.
#[allow(clippy::too_many_arguments)]
async fn match_payload_to_rows(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    query: &crate::engine::graph::pattern::ast::MatchQuery,
    payload: &crate::bridge::envelope::Payload,
    column_names: &[String],
    cut: graph_dispatch::DocCut,
    txn_id: Option<crate::types::TxnId>,
) -> Result<Vec<DdlResult>, DdlError> {
    let merged = graph_dispatch::decode_match_rows(payload.as_ref())
        .map_err(|e| DdlError::internal(format!("invalid match result rows: {e}")))?;
    let rows = graph_dispatch::finish_match_rows_with_docs(
        state,
        identity,
        database_id,
        query,
        merged,
        cut,
        txn_id,
    )
    .await
    .map_err(|e| DdlError::from_error(&e))?;
    let out_rows: Vec<ShapedRow> = rows
        .into_iter()
        .map(|fields| {
            column_names
                .iter()
                .map(|name| {
                    (
                        name.clone(),
                        fields.get(name).cloned().unwrap_or(Value::Null),
                    )
                })
                .collect()
        })
        .collect();
    Ok(vec![DdlResult::Rows(ShapedRows::from_rows(
        column_names.to_vec(),
        ShapedRows::text_types(column_names.len()),
        out_rows,
    ))])
}

// Tenant-prefix stripping lives in the Data Plane, in
// `engine::graph::pattern::executor::rows_to_msgpack`, so every
// `GraphOp::Match` consumer (pgwire, native, HTTP) receives
// already-unscoped node ids on the wire.
