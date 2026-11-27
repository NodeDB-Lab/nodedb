// SPDX-License-Identifier: BUSL-1.1

//! HashJoin input-slot resolution: embed Broadcast/Gather children as inline
//! `ProviderScan`s and gather cross-node build sides on the coordinator.

use nodedb_physical::physical_plan::{
    ExchangeMode, ExchangeOp, GatheredSource, PhysicalPlan, QueryOp,
};

use crate::bridge::envelope::describe_row_context;
use crate::control::server::exchange::read_scope::ReadScope;
use crate::control::state::SharedState;
use crate::data::executor::response_codec::{RowContext, flatten_rows_in_context};

use crate::control::server::exchange::full_scan::{ScanSide, read_set_scan_plan};
use crate::control::server::exchange::gather::gather_all_vshards;
use crate::control::server::exchange::gather_outcome::GatherOutcome;

use super::array_read_rows::is_cluster_array_read;
use super::capture::DistributedReadCapture;
use super::exchange::{
    ChildRows, emits_search_hits, materialize_child_rows, provider_scan_of_rows,
};
use crate::control::server::shared::authorization::gathered_sources;

/// Resolve a `HashJoin` input slot.
///
/// When the slot contains an `Exchange{Broadcast}` child, gathers the child to
/// the coordinator and replaces the slot with a `ProviderScan{None, rows}`.
/// When the slot is already a `ProviderScan{None, ..}` or `None`, it is
/// returned unchanged.
///
/// `captures` accumulates one [`DistributedReadCapture`] per collection an
/// embedded `Exchange{Broadcast}` or `Exchange{Gather}` input read
/// (in-transaction reads only), so the materialized side is validated at
/// commit like every other distributed read. Inside a transaction every scan
/// side of a join arrives here embedded, and its join names no collection.
pub(super) async fn resolve_join_input(
    state: &SharedState,
    scope: ReadScope<'_>,
    input: Option<Box<PhysicalPlan>>,
    captures: &mut Vec<DistributedReadCapture>,
) -> crate::Result<Option<Box<PhysicalPlan>>> {
    let database_id = scope.database_id;
    let Some(boxed) = input else {
        return Ok(None);
    };

    match *boxed {
        // Search hits carry a surrogate and a stored body: the join reads
        // them as rows only after the body's columns and the primary key are
        // resolved, as every other consumer of a search result does.
        PhysicalPlan::Query(QueryOp::Exchange(ExchangeOp {
            child,
            mode: ExchangeMode::Broadcast | ExchangeMode::Gather { .. },
        })) if emits_search_hits(&child) => {
            Box::pin(search_hits_input(state, scope, captures, *child)).await
        }

        PhysicalPlan::Query(QueryOp::Exchange(ExchangeOp {
            child,
            mode: ExchangeMode::Broadcast,
        })) => {
            // Gather the broadcast child to the coordinator, then embed its
            // rows as one msgpack array in an inline ProviderScan.
            //
            // The Data-Plane executor materialises the ProviderScan via
            // `response_with_payload(rows)`, producing a Response whose
            // payload is exactly those rows. `decode_response_to_docs` in
            // `hash_handlers.rs` then reads that Response as a msgpack
            // array, so the two shapes match.
            // The gather reads every vShard of the child from its owner, not
            // only the groups this node replicates, and confirms each leg as
            // `scope` requires.
            let sources = gathered_sources(&child, database_id)?;
            let array_rows = is_cluster_array_read(&child);
            let row_context = describe_row_context(&child);
            let outcome = Box::pin(gather_all_vshards(state, *child, scope)).await?;
            capture_gathered_reads(state, scope, &sources, &outcome, captures)?;
            let rows = relational_rows(array_rows, &outcome, false, row_context)?;
            Ok(Some(Box::new(provider_scan_of_rows(rows, sources))))
        }

        // Exchange{Shuffle} inside a join input is never a shape the emit
        // produces: a shuffle wraps a WHOLE hash join (the root arm), so it
        // cannot appear as one join's input. Reject with a clear message rather
        // than speculatively implementing an unreachable nesting.
        PhysicalPlan::Query(QueryOp::Exchange(ExchangeOp {
            mode: ExchangeMode::Shuffle { .. },
            ..
        })) => Err(crate::Error::Internal {
            detail: "ExchangeMode::Shuffle is only valid wrapping a complete hash join, \
                     not as a join input"
                .into(),
        }),

        // Exchange{ShuffleAggregate} inside a join input is never a shape the
        // emit produces: a shuffle-aggregate wraps a WHOLE root aggregate, so it
        // cannot appear as one join's input. Reject with a clear message rather
        // than speculatively implementing an unreachable nesting (mirrors the
        // Shuffle rejection above).
        PhysicalPlan::Query(QueryOp::Exchange(ExchangeOp {
            mode: ExchangeMode::ShuffleAggregate { .. },
            ..
        })) => Err(crate::Error::Internal {
            detail: "ExchangeMode::ShuffleAggregate is only valid wrapping a complete root \
                     aggregate, not as a join input"
                .into(),
        }),

        // Exchange{Gather} inside a join input: unusual but execute and embed.
        PhysicalPlan::Query(QueryOp::Exchange(ExchangeOp {
            child,
            mode: ExchangeMode::Gather { as_aggregate },
        })) => {
            let sources = gathered_sources(&child, database_id)?;
            let array_rows = is_cluster_array_read(&child);
            let row_context = describe_row_context(&child);
            // Read from every vShard's owner, as the Broadcast arm does.
            let outcome = Box::pin(gather_all_vshards(state, *child, scope)).await?;
            capture_gathered_reads(state, scope, &sources, &outcome, captures)?;
            let rows = relational_rows(array_rows, &outcome, as_aggregate, row_context)?;
            Ok(Some(Box::new(provider_scan_of_rows(rows, sources))))
        }

        // A LATERAL join reads its outer side on the coordinator, and a tail
        // runs over rows the coordinator gathers. Either side becomes the
        // rows it answers.
        side @ PhysicalPlan::Query(
            QueryOp::LateralTopK { .. } | QueryOp::LateralLoop { .. } | QueryOp::PostProcess { .. },
        ) => match Box::pin(materialize_child_rows(state, scope, captures, side)).await? {
            ChildRows::Rows { rows, sources } => {
                Ok(Some(Box::new(provider_scan_of_rows(rows, sources))))
            }
            ChildRows::Passthrough(_) => Err(crate::Error::Internal {
                detail: "a materialized join input resolved to a root result".into(),
            }),
        },

        // Already resolved (ProviderScan{None, ..} or any other plan):
        // pass through.
        other => Ok(Some(Box::new(other))),
    }
}

/// Capture every collection a gathered join input read, for the transaction
/// read-set: one bare full-collection scan per collection, at the vShards the
/// gather read. Each scan names one collection, so the record seam homes and
/// validates each collection on its own. A source that read no collection
/// (constant rows) has nothing to validate. Autocommit reads capture nothing.
fn capture_gathered_reads(
    state: &SharedState,
    scope: ReadScope<'_>,
    sources: &[GatheredSource],
    outcome: &GatherOutcome,
    captures: &mut Vec<DistributedReadCapture>,
) -> crate::Result<()> {
    if scope.txn_id.is_none() {
        return Ok(());
    }
    for source in sources {
        let GatheredSource::Collection(collection) = source else {
            continue;
        };
        // A collection the catalog no longer holds still records its read,
        // as an absence read: a concurrent create-and-populate conflicts.
        let scan_plan = read_set_scan_plan(
            state,
            scope.database_id,
            scope.tenant_id,
            ScanSide::read_set_only(collection),
        )?;
        captures.push(DistributedReadCapture {
            scan_plan,
            read_vshards: outcome.read_vshards.clone(),
        });
    }
    Ok(())
}

/// The rows of a search-hit join input, inlined as a `ProviderScan`. Kept out
/// of [`resolve_join_input`] so that function's frame stays small: the
/// resolution recurses once per nested join input.
async fn search_hits_input(
    state: &SharedState,
    scope: ReadScope<'_>,
    captures: &mut Vec<DistributedReadCapture>,
    child: PhysicalPlan,
) -> crate::Result<Option<Box<PhysicalPlan>>> {
    match Box::pin(materialize_child_rows(state, scope, captures, child)).await? {
        ChildRows::Rows { rows, sources } => {
            Ok(Some(Box::new(provider_scan_of_rows(rows, sources))))
        }
        ChildRows::Passthrough(_) => Err(crate::Error::Internal {
            detail: "a search join input resolved to a root result".into(),
        }),
    }
}

/// Gather a HashJoin build collection across all vShards and inline it as a
/// `ProviderScan`.
///
/// Looks up the side's engine in the catalog, builds a full-collection scan
/// under that side's read policy, gathers it across all vShards via the
/// gateway, and embeds the merged rows as a `ProviderScan{provider: None, rows}`
/// — mirroring the embedding shape used by `resolve_join_input`.
///
/// `side` carries the collection together with the RLS filters injected for
/// it, so the gathered rows are filtered per side *before* the join, exactly
/// as the local name-scan this gather replaces filtered them.
///
/// The build side is always gathered, never scanned by name on the probe's
/// core: a by-name scan there reads only that core's part of a sharded
/// collection. A collection the catalog does not hold is a
/// `CollectionNotFound` error, and one dropped since planning is
/// `CollectionDeactivated` (see [`require_full_scan_plan`]).
///
/// [`require_full_scan_plan`]: crate::control::server::exchange::full_scan::require_full_scan_plan
pub(super) async fn gather_join_build_side(
    state: &SharedState,
    scope: ReadScope<'_>,
    side: ScanSide<'_>,
    captures: &mut Vec<DistributedReadCapture>,
) -> crate::Result<Box<PhysicalPlan>> {
    let ReadScope {
        database_id,
        tenant_id,
        txn_id,
        ..
    } = scope;
    // Build an unprojected full-collection scan for the engine via the shared
    // builder, carrying this side's read policy. The build side of a hash join
    // must be COMPLETE (every build row is needed for correct match output),
    // so a collection the catalog cannot resolve is an error, never a by-name
    // scan; the shared builder uses an unbounded scan, which is
    // allocation-safe (see `full_scan`).
    let scan_plan = crate::control::server::exchange::full_scan::require_full_scan_plan(
        state,
        database_id,
        tenant_id,
        side,
    )?;

    // Capture the build/right collection's read for the transaction read-set:
    // its own bare full-collection scan plan + the vShards its gather reads.
    // Without it the build side stays out of the read-set, and a concurrent
    // write to it between the in-transaction read and COMMIT goes undetected.
    // Clone before the scan plan is moved into the gather; in-transaction
    // reads only.
    let capture_plan = if txn_id.is_some() {
        Some(scan_plan.clone())
    } else {
        None
    };

    // `Box::pin` breaks the async-fn recursion cycle: `gather_all_vshards`
    // dispatches through the gateway, which re-enters `resolve_exchange_in_plan`
    // → `resolve_exchange` → here. The cycle terminates at runtime (the scan
    // plan is Exchange-free), but the future must be heap-indirected so its size
    // is finite.
    let sources = gathered_sources(&scan_plan, database_id)?;
    let row_context = describe_row_context(&scan_plan);
    let outcome = Box::pin(gather_all_vshards(state, scan_plan, scope)).await?;

    if let Some(scan_plan) = capture_plan {
        captures.push(DistributedReadCapture {
            scan_plan,
            read_vshards: outcome.read_vshards.clone(),
        });
    }

    Ok(Box::new(provider_scan_of_rows(
        flatten_rows_in_context(&outcome.merged_rows(false)?, row_context)?,
        sources,
    )))
}

/// The relational rows of a gathered join input. A cluster array read
/// (`array_rows`) keeps its rows as it emits them. Any other plan's merged
/// rows flatten under `row_context`, the row shape of the gathered plan: a
/// scan's `{id, data}` envelopes unwrap, and flat rows stay as they are.
/// `as_aggregate` finalizes the merged rows of a `Gather{as_aggregate}`.
fn relational_rows(
    array_rows: bool,
    outcome: &GatherOutcome,
    as_aggregate: bool,
    row_context: RowContext,
) -> crate::Result<Vec<u8>> {
    if array_rows {
        return outcome.merged_array();
    }
    flatten_rows_in_context(&outcome.merged_rows(as_aggregate)?, row_context)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data::executor::response_codec::encode_binary_rows;
    use nodedb_physical::physical_plan::{DocumentOp, SetOpKind};
    use nodedb_types::{DatabaseId, QualifiedCollection, Value};

    fn scan() -> PhysicalPlan {
        PhysicalPlan::Document(DocumentOp::Scan {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
            filters: Vec::new(),
            limit: 10,
            offset: 0,
            sort_keys: Vec::new(),
            distinct: false,
            projection: Vec::new(),
            computed_columns: Vec::new(),
            window_functions: Vec::new(),
            system_time: nodedb_types::SystemTimeScope::Current,
            valid_at_ms: None,
            prefilter: None,
        })
    }

    /// A gathered derived table: its rows are flat relational rows.
    fn subquery() -> PhysicalPlan {
        PhysicalPlan::Query(QueryOp::Exchange(ExchangeOp {
            child: Box::new(PhysicalPlan::Query(QueryOp::SetOp {
                inputs: vec![scan(), scan()],
                op: SetOpKind::UnionAll,
                columns: vec![
                    vec!["k".to_string(), "data".to_string()],
                    vec!["k".to_string(), "data".to_string()],
                ],
                computed: vec![Vec::new(), Vec::new()],
            })),
            mode: ExchangeMode::Gather {
                as_aggregate: false,
            },
        }))
    }

    fn row(k: i64, data: Value) -> Vec<u8> {
        nodedb_types::value_to_msgpack(&Value::Object(
            [
                ("k".to_string(), Value::Integer(k)),
                ("data".to_string(), data),
            ]
            .into(),
        ))
        .unwrap()
    }

    /// A JOIN input from a subquery whose rows are `{k, data}` keeps both
    /// columns: the row shape comes from the plan, so a column named `data`
    /// is never read as a scan envelope's body.
    #[test]
    fn subquery_rows_named_k_and_data_keep_both_columns() {
        let rows = vec![
            row(
                1,
                Value::Object([("x".to_string(), Value::Integer(1))].into()),
            ),
            row(2, Value::String("y".into())),
        ];
        let outcome = GatherOutcome::without_reads(vec![encode_binary_rows(&rows)]);
        let context = describe_row_context(&subquery());
        assert_eq!(context, RowContext::Flat);
        assert_eq!(
            relational_rows(false, &outcome, false, context).unwrap(),
            encode_binary_rows(&rows)
        );
    }

    /// The same rows under a scan's row shape are not envelopes: they carry
    /// no `id`, so the split is an error, never a guess.
    #[test]
    fn flat_rows_under_a_scan_shape_are_an_error() {
        let rows = vec![row(1, Value::Integer(1))];
        let outcome = GatherOutcome::without_reads(vec![encode_binary_rows(&rows)]);
        assert!(matches!(
            relational_rows(false, &outcome, false, describe_row_context(&scan())),
            Err(crate::Error::Codec { .. })
        ));
    }
}
