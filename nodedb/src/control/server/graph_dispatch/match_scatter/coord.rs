// SPDX-License-Identifier: BUSL-1.1

//! Top-level scatter orchestration, result feeding, frontier resolution,
//! dedup/encode, and shared utilities used across the scatter sub-modules.

use std::collections::HashSet;

use crate::bridge::envelope::Payload;
use crate::control::gateway::RouteDecision;
use crate::control::gateway::live_leaders::resolve_live_decision;
use crate::control::state::SharedState;
use crate::engine::graph::pattern::executor::{
    BindingRow, UnresolvedExpansion, VarLenResume, row_fingerprint, rows_to_msgpack,
};
use crate::types::{DatabaseId, TenantId, VShardId};
use nodedb_cluster::distributed_graph::{
    DistributedMatchCoordinator, PatternContinuation, ResolvedContinuationArgs, ShardMatchResult,
};

use crate::control::server::graph_dispatch::match_broadcast::GraphRead;

use super::resume_queue::{PendingResume, resume_seed_key, resume_to_pending};
use super::round_loop::{dispatch_continuations, dispatch_resumes};
use super::round_zero::scatter_round_zero;

/// Anti-livelock ceiling on variable-length resume paging rounds.
///
/// The pattern's triple count (`max_rounds`) bounds cross-shard *hops*, but it
/// does NOT bound variable-length expansion *paging depth*: a single capped
/// triple can require many resume rounds to drain (one per cap re-fire), and the
/// coordinator has no live `|V|` to derive a tighter bound from. This generous
/// ceiling guarantees termination for pathological patterns (e.g. dense graphs
/// with a wide `*min..max` range) without truncating any realistic workload.
/// Exhausting it with cursors still pending sets the outcome's `partial` flag —
/// it is the single, surfaced backstop, never a silent drop.
const MAX_RESUME_ROUNDS: u32 = 10_000;

/// Ceiling on the per-pattern cross-shard hop-round budget (see
/// [`pattern_round_budget`]). Bounds an unbounded `[*]` traversal (whose
/// `max_hops` is near `usize::MAX`) to a large but finite number of rounds so
/// the budget cannot overflow; a pattern that genuinely needs more rounds than
/// this surfaces as `partial` rather than looping.
const MAX_TRAVERSAL_ROUNDS: usize = 10_000;

/// Result of a cross-shard MATCH scatter: the deduped binding rows as the bare
/// msgpack array shape `match_payload_to_response` expects, plus a `partial`
/// flag set ONLY on a real, unrecoverable partial: the coordinator exhausted
/// `max_rounds` with continuations still pending, or exhausted
/// `MAX_RESUME_ROUNDS` with variable-length resume cursors still pending. A
/// shard truncation that yields a resume cursor is RECOVERABLE — it is drained
/// across resume rounds and does NOT set `partial`.
pub struct MatchScatterOutcome {
    pub rows_payload: Payload,
    pub partial: bool,
}

/// One shard's round-0 / round-N result tagged with the node that produced it.
///
/// The emitting node id is required for the self-leaf drop: a frontier entry
/// whose owning node equals the node that emitted it is a true local leaf, not
/// a cross-shard ghost.
pub(super) struct TaggedShardResult {
    pub(super) emitting_node: u64,
    pub(super) rows: Vec<BindingRow>,
    pub(super) frontier: Vec<UnresolvedExpansion>,
    /// The variable-length truncation resume cursor(s) this shard produced,
    /// tagged (by `emitting_node`) like the frontier. A node fanned across
    /// cores can truncate on several at once, hence a `Vec`. Decoded from the
    /// shard's `{rows, frontier, resume}` envelope (local OR remote). The
    /// coordinator's resume re-dispatch path consumes these to re-issue
    /// `MatchVarLenResume` plans, draining a capped expansion across rounds
    /// until the full result set is returned.
    pub(super) resume: Vec<VarLenResume>,
}

/// Orchestrate a cross-shard MATCH. Caller guarantees cluster mode
/// (`cluster_routing.is_some()`); single-node never enters here.
///
/// `read.txn_id` is threaded onto every LOCAL scatter/resume leg so this node's
/// cores merge the transaction's staged edge overlay for read-your-own-writes;
/// remote legs read committed CSR (multi-node overlay forwarding is a separate
/// unit). `read.linearizable` makes every leg confirm its groups where it is
/// served.
pub async fn scatter_match(
    state: &SharedState,
    tenant_id: TenantId,
    database_id: DatabaseId,
    query_bytes: Vec<u8>,
    deadline_ms: u64,
    read: GraphRead,
) -> crate::Result<MatchScatterOutcome> {
    // Round budget = the maximum number of hops the pattern can take (summed
    // per-triple `max_hops`), since each round advances every frontier by one
    // hop and a variable-length triple crossing shard boundaries spends one
    // round per hop. A correctness-derived bound, not an arbitrary cap.
    let max_rounds = pattern_round_budget(&query_bytes).max(1) as u32;
    let mut coordinator = DistributedMatchCoordinator::new(max_rounds);

    let mut partial = false;

    // Variable-length resume cursors awaiting re-dispatch. A frontier-hop
    // continuation lives in the coordinator's pending queue; a varlen-paging
    // resume lives here (its cursor type is a nodedb-crate type, kept on the
    // Control-Plane side). Both feed back through `feed_result`, so a resume can
    // emit a fresh frontier (→ coordinator) and a fresh resume (→ this queue),
    // and they round-trip naturally.
    let mut pending_resumes: Vec<PendingResume> = Vec::new();
    // Seeds (anchor + frontier + depth) already dispatched as resumes. Boundary
    // continuation cursors are visited-less by contract, so without this the
    // coordinator re-dispatches the same boundary every round and the pending
    // queue fans out until it exhausts a core's dispatch admission queue. See
    // `resume_seed_key`.
    let mut dispatched_seeds: std::collections::HashSet<u64> = std::collections::HashSet::new();
    let mut resume_rounds: u32 = 0;
    // Latches once the coordinator's hop budget (`max_rounds`) is exhausted with
    // continuations still pending, so the loop stops re-attempting `advance()`
    // (which will spin) but keeps draining any remaining resume cursors.
    let mut continuations_exhausted = false;

    // ---- Round 0: scatter the Match plan to local + every remote owner. ----
    let (round0, reads) = scatter_round_zero(
        state,
        tenant_id,
        database_id,
        &query_bytes,
        deadline_ms,
        read,
    )
    .await?;
    for tagged in round0 {
        feed_result(
            state,
            &mut coordinator,
            &mut pending_resumes,
            &mut dispatched_seeds,
            tagged,
        )?;
    }

    // ---- Round loop: drain both frontier continuations AND varlen resumes. ----
    while (coordinator.has_pending() && !continuations_exhausted) || !pending_resumes.is_empty() {
        // Frontier continuations: bounded by the pattern's hop count.
        if coordinator.has_pending() && !continuations_exhausted {
            if !coordinator.advance() {
                // Exhausted max_rounds with hops still pending: surface as
                // partial rather than silently dropping the continuations.
                // Latch so the loop stops re-attempting `advance()` (it will
                // spin) but still drains any pending resume cursors below.
                if coordinator.has_pending() {
                    partial = true;
                }
                continuations_exhausted = true;
            } else {
                let pending = coordinator.take_all_pending();
                let tagged = dispatch_continuations(
                    state,
                    tenant_id,
                    database_id,
                    &query_bytes,
                    deadline_ms,
                    read,
                    pending,
                )
                .await?;
                for t in tagged {
                    feed_result(
                        state,
                        &mut coordinator,
                        &mut pending_resumes,
                        &mut dispatched_seeds,
                        t,
                    )?;
                }
            }
        }

        // Variable-length resume cursors: bounded by MAX_RESUME_ROUNDS, a
        // separate paging budget (hops do not bound paging depth).
        if !pending_resumes.is_empty() {
            if resume_rounds >= MAX_RESUME_ROUNDS {
                // Budget exhausted with cursors pending: the surfaced backstop.
                // Never drop cursors silently.
                partial = true;
                break;
            }
            resume_rounds += 1;
            // Take the current batch so this round cannot spin on the same
            // cursors. Progress is guaranteed two ways: a cap-truncation resume
            // re-enqueues as a fresh, advanced cursor, and every resume seed is
            // deduped in `feed_result` (see `dispatched_seeds`) so a visited-less
            // boundary continuation is dispatched at most once per anchor/depth.
            let batch = std::mem::take(&mut pending_resumes);
            let tagged = dispatch_resumes(
                state,
                tenant_id,
                database_id,
                &query_bytes,
                deadline_ms,
                read,
                batch,
            )
            .await?;
            for t in tagged {
                feed_result(
                    state,
                    &mut coordinator,
                    &mut pending_resumes,
                    &mut dispatched_seeds,
                    t,
                )?;
            }
        }
    }

    // ---- Dedup + encode. ----
    let rows_payload = dedup_and_encode(&coordinator.completed)?;
    // Every vShard round 0 read joins the transaction read-set.
    reads.publish(
        tenant_id,
        database_id,
        pattern_collection(database_id, &query_bytes),
    );
    Ok(MatchScatterOutcome {
        rows_payload,
        partial,
    })
}

/// Convert a tagged shard result into a `ShardMatchResult` (filtering its
/// frontier to genuine cross-shard continuations) and feed it to the
/// coordinator. Any variable-length resume cursor(s) the shard produced are
/// routed back to their owning node and appended to `pending_resumes` for
/// re-dispatch.
///
/// A truncation that yields a resume cursor is RECOVERABLE (drained across
/// resume rounds) and is enqueued rather than surfaced — so this
/// reports no partial. The only surfaced partials come from the coordinator's
/// hop budget and the resume-round budget, both handled in `scatter_match`.
pub(super) fn feed_result(
    state: &SharedState,
    coordinator: &mut DistributedMatchCoordinator,
    pending_resumes: &mut Vec<PendingResume>,
    dispatched_seeds: &mut std::collections::HashSet<u64>,
    tagged: TaggedShardResult,
) -> crate::Result<()> {
    let TaggedShardResult {
        emitting_node,
        rows,
        frontier,
        resume,
    } = tagged;

    // Enqueue each resume cursor, routed back to the node owning its surviving
    // frontier. Degenerate (empty-frontier) cursors are skipped, and a seed
    // (anchor + frontier + depth) already dispatched this scatter is skipped so
    // visited-less boundary continuations converge instead of fanning out.
    for cursor in resume {
        if !dispatched_seeds.insert(resume_seed_key(&cursor)?) {
            continue;
        }
        if let Some(pending) = resume_to_pending(state, cursor)? {
            pending_resumes.push(pending);
        }
    }

    let continuations = frontier_to_continuations(state, emitting_node, frontier)?;
    coordinator.add_shard_result(ShardMatchResult {
        // shard_id is informational on the coordinator; tag with the emitting
        // node id (the routing decision already lives in each continuation).
        shard_id: emitting_node as u32,
        completed_rows: rows,
        continuations,
    });
    Ok(())
}

/// Convert a shard's `UnresolvedExpansion` frontier into cross-shard
/// `PatternContinuation`s, applying the self-leaf drop.
///
/// A frontier entry's `node_name` is resolved to its owning node via
/// [`resolve_decision`]. If the owner is the SAME node that emitted the entry,
/// it is a true local leaf (the shard already held its edges and found none) —
/// DROP it. Otherwise emit a continuation targeting the owning vShard.
fn frontier_to_continuations(
    state: &SharedState,
    emitting_node: u64,
    frontier: Vec<UnresolvedExpansion>,
) -> crate::Result<Vec<PatternContinuation>> {
    let mut out = Vec::new();
    for entry in frontier {
        let target_vshard = VShardId::from_key(entry.node_name.as_bytes()).as_u32();
        let decision = resolve_live_decision(state, target_vshard);
        let owner_node = match decision {
            RouteDecision::Local => state.node_id,
            RouteDecision::Remote { node_id, .. } => node_id,
            RouteDecision::LeaderUnknown { vshard_id } => {
                return Err(crate::Error::NotLeader {
                    vshard_id: VShardId::new((vshard_id % VShardId::COUNT as u64) as u32),
                    leader_node: 0,
                    leader_addr: String::new(),
                    leader_term: 0,
                });
            }
            RouteDecision::Broadcast { .. } => {
                return Err(crate::Error::Internal {
                    detail: "match scatter: resolve_decision returned Broadcast for a \
                             single vShard"
                        .into(),
                });
            }
        };
        // Self-leaf drop: the frontier node is owned by the very shard that
        // emitted it — its own pass already had the edges and found none.
        if owner_node == emitting_node {
            continue;
        }
        out.push(PatternContinuation::from_resolved(
            ResolvedContinuationArgs {
                target_shard: target_vshard,
                source_shard: emitting_node as u32,
                bindings: entry.partial_row,
                next_triple_idx: entry.triple_idx,
                start_node: entry.node_name,
                start_binding: entry.binding_var,
            },
        ));
    }
    Ok(out)
}

/// Decode a bare msgpack rows array into typed binding rows
/// ([`crate::control::server::graph_dispatch::decode_match_rows`]).
pub(super) fn decode_rows(payload: &Payload) -> crate::Result<Vec<BindingRow>> {
    crate::control::server::graph_dispatch::decode_match_rows(payload.as_ref())
}

/// Dedup completed rows by their canonical fingerprint and encode them into
/// the bare msgpack array shape `match_payload_to_response` expects.
///
/// Cross-shard union can legitimately overlap (undirected / edge cases), so we
/// ALWAYS dedup — not only when `RETURN DISTINCT` was requested.
fn dedup_and_encode(rows: &[BindingRow]) -> crate::Result<Payload> {
    let mut seen: HashSet<Vec<u8>> = HashSet::new();
    let mut deduped: Vec<BindingRow> = Vec::with_capacity(rows.len());
    for row in rows {
        if seen.insert(row_fingerprint(row)?) {
            deduped.push(row.clone());
        }
    }
    let bytes = rows_to_msgpack(&deduped)?;
    Ok(Payload::from_vec(bytes))
}

/// The database-qualified collection a serialized `MatchQuery` is scoped to
/// with `IN '<collection>'`, or `None` for a pattern over every collection.
fn pattern_collection(database_id: DatabaseId, query_bytes: &[u8]) -> Option<String> {
    use crate::engine::graph::pattern::ast::MatchQuery;
    let query: MatchQuery = zerompk::from_msgpack(query_bytes).ok()?;
    query.collection.map(|bare| {
        nodedb_types::QualifiedCollection::new(database_id, &bare)
            .as_str()
            .to_owned()
    })
}

/// Count the total pattern triples across every clause/chain in the serialized
/// `MatchQuery`. Used to bound the continuation rounds. A malformed query (or a
/// query with no triples) yields 0 — the caller floors `max_rounds` at 1.
/// Upper bound on cross-shard continuation rounds a pattern can require.
///
/// Each round advances every live frontier by at most ONE hop, so the budget
/// must cover the maximum number of hops the pattern can take. A fixed-length
/// triple is one hop; a variable-length triple `*min..max` is up to `max` hops,
/// and when its chain crosses a shard boundary on (nearly) every hop, each hop
/// becomes its own continuation round. Summing per-triple `max_hops` is the
/// correctness-derived bound — undercounting (e.g. counting a varlen triple as
/// one) starves the frontier and the query can never complete. Saturating-summed
/// and capped at [`MAX_TRAVERSAL_ROUNDS`] so an unbounded `[*]` (max_hops near
/// `usize::MAX`) yields a large finite budget rather than overflowing.
fn pattern_round_budget(query_bytes: &[u8]) -> usize {
    use crate::engine::graph::pattern::ast::MatchQuery;
    let query: MatchQuery = match zerompk::from_msgpack(query_bytes) {
        Ok(q) => q,
        Err(_) => return 0,
    };
    query
        .clauses
        .iter()
        .flat_map(|c| c.patterns.iter())
        .flat_map(|chain| chain.triples.iter())
        .map(|triple| triple.edge.max_hops.max(1))
        .fold(0usize, |acc, hops| acc.saturating_add(hops))
        .min(MAX_TRAVERSAL_ROUNDS)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::graph::csr::CsrIndex;
    use crate::engine::graph::edge_store::EdgeStore;
    use crate::engine::graph::pattern::compiler::parse;
    use crate::engine::graph::pattern::executor::{
        DocumentCut, MatchExecCtx, PropertyLookup, VarLenCaps, execute, finish_match_rows,
    };
    use crate::engine::sparse::btree::SparseEngine;
    use nodedb_types::Value;

    fn make_graph(
        edges: &[(&str, &str, &str)],
    ) -> (CsrIndex, EdgeStore, SparseEngine, tempfile::TempDir) {
        use crate::engine::graph::edge_store::EdgeRef;
        use nodedb_types::TenantId;

        let dir = tempfile::tempdir().unwrap();
        let store = EdgeStore::open(&dir.path().join("edges.redb")).unwrap();
        let sparse = SparseEngine::open(&dir.path().join("sparse.redb")).unwrap();
        let mut order = 0i64;
        for &(src, label, dst) in edges {
            order += 1;
            store
                .put_edge_versioned(
                    EdgeRef::new(
                        DatabaseId::DEFAULT,
                        TenantId::new(1),
                        "col",
                        src,
                        label,
                        dst,
                    ),
                    b"",
                    order,
                    order,
                    i64::MAX,
                )
                .unwrap();
        }
        let csr = crate::engine::graph::csr::rebuild::rebuild_from_store(&store).unwrap();
        (csr, store, sparse, dir)
    }

    fn run_scatter_pipeline(edges: &[(&str, &str, &str)], sql: &str) -> Vec<BindingRow> {
        let (csr, store, sparse, _dir) = make_graph(edges);
        let props = PropertyLookup {
            sparse: &sparse,
            csr: &csr,
            database_id: 0,
            tenant_id: 1,
            collection: Some("col"),
            document_cut: DocumentCut::Plain,
            edge_cut: Default::default(),
            staged_edges: None,
            strict_schema: None,
        };
        let query = parse(sql).expect("parse MATCH");
        let outcome = execute(
            &query,
            MatchExecCtx {
                csr: &csr,
                edge_store: &store,
                frontier_bitmap: None,
                is_remote_node: None,
                varlen_caps: VarLenCaps::default(),
                props: &props,
                overlay: None,
            },
        )
        .expect("execute MATCH");
        let payload = dedup_and_encode(&outcome.rows).expect("dedup_and_encode");
        let merged = decode_rows(&payload).expect("decode_rows");
        finish_match_rows(&query, merged).expect("finish_match_rows")
    }

    #[test]
    fn scatter_dedup_keeps_distinct_matches_with_equal_return_rows() {
        let edges = [
            ("a", "knows", "b"),
            ("a", "knows", "c"),
            ("b", "knows", "d"),
            ("c", "knows", "d"),
            ("d", "knows", "e"),
            ("e", "knows", "f"),
        ];
        let mut dsts: Vec<String> =
            run_scatter_pipeline(&edges, "MATCH (a)-[:knows]->(b) RETURN b")
                .into_iter()
                .map(|r| {
                    assert_eq!(r.len(), 1, "hidden keys must be stripped: {r:?}");
                    r["b"].as_str().unwrap().to_string()
                })
                .collect();
        dsts.sort();
        assert_eq!(dsts, vec!["b", "c", "d", "d", "e", "f"]);

        let mut distinct_dsts: Vec<String> =
            run_scatter_pipeline(&edges, "MATCH (a)-[:knows]->(b) RETURN DISTINCT b")
                .into_iter()
                .map(|r| r["b"].as_str().unwrap().to_string())
                .collect();
        distinct_dsts.sort();
        assert_eq!(distinct_dsts, vec!["b", "c", "d", "e", "f"]);

        let limited = run_scatter_pipeline(
            &edges,
            "MATCH (a)-[:knows]->(b) RETURN b ORDER BY b LIMIT 4",
        );
        let limited_dsts: Vec<&str> = limited.iter().map(|r| r["b"].as_str().unwrap()).collect();
        assert_eq!(limited_dsts, vec!["b", "c", "d", "d"]);
    }

    #[test]
    fn scatter_dedup_collapses_duplicate_shard_answer_for_same_match() {
        let edges = [("b", "knows", "d"), ("c", "knows", "d")];
        let (csr, store, sparse, _dir) = make_graph(&edges);
        let props = PropertyLookup {
            sparse: &sparse,
            csr: &csr,
            database_id: 0,
            tenant_id: 1,
            collection: Some("col"),
            document_cut: DocumentCut::Plain,
            edge_cut: Default::default(),
            staged_edges: None,
            strict_schema: None,
        };
        let query = parse("MATCH (a)-[:knows]->(b) RETURN b").expect("parse MATCH");
        let shard_a = execute(
            &query,
            MatchExecCtx {
                csr: &csr,
                edge_store: &store,
                frontier_bitmap: None,
                is_remote_node: None,
                varlen_caps: VarLenCaps::default(),
                props: &props,
                overlay: None,
            },
        )
        .expect("execute")
        .rows;
        let mut combined = shard_a.clone();
        combined.extend(shard_a);
        let payload = dedup_and_encode(&combined).expect("dedup_and_encode");
        let rows = finish_match_rows(&query, decode_rows(&payload).expect("decode")).unwrap();
        assert_eq!(
            rows.len(),
            2,
            "duplicate shard answers collapse while the two distinct matches survive: {rows:?}"
        );
        assert!(rows.iter().all(|r| r["b"] == Value::String("d".into())));
    }

    #[test]
    fn scatter_dedup_keeps_distinct_anonymous_node_and_untyped_edge_matches() {
        let edges = [("b", "knows", "d"), ("c", "knows", "d")];
        let anon_src = run_scatter_pipeline(&edges, "MATCH ()-[:knows]->(b) RETURN b");
        assert_eq!(anon_src.len(), 2, "anonymous src matches: {anon_src:?}");

        let anon_src_unprojected = run_scatter_pipeline(&edges, "MATCH ()-[:knows]->(b)");
        assert_eq!(
            anon_src_unprojected.len(),
            2,
            "unprojected anonymous src matches: {anon_src_unprojected:?}"
        );
        assert!(
            anon_src_unprojected.iter().all(|r| r.len() == 1),
            "hidden keys stripped on unprojected anonymous match"
        );

        let anon_distinct =
            run_scatter_pipeline(&edges, "MATCH ()-[:knows]->(b) RETURN DISTINCT b");
        assert_eq!(anon_distinct.len(), 1);

        let multi_edges = [("a", "knows", "b"), ("a", "likes", "b")];
        let untyped = run_scatter_pipeline(&multi_edges, "MATCH (a)-[]->(b) RETURN a, b");
        assert_eq!(untyped.len(), 2, "distinct edge labels kept: {untyped:?}");

        let untyped_distinct =
            run_scatter_pipeline(&multi_edges, "MATCH (a)-[]->(b) RETURN DISTINCT a, b");
        assert_eq!(untyped_distinct.len(), 1);
    }
}
