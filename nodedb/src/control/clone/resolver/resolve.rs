// SPDX-License-Identifier: BUSL-1.1

//! `resolve_read`: walk the clone chain for ONE physical task and build its
//! source-side twins.

use nodedb_types::{CloneOrigin, CloneStatus, DatabaseId, Lsn, TenantId};

use crate::control::state::SharedState;
use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};

use super::super::metadata::ClonePredicatesNote;
use super::refusal::{SourceRewrite, collect_plan_collections};
use super::rewrite::rewrite_plan_for_source;

/// Parameters for the clone read resolver.
pub struct CloneReadParams {
    /// The system-time ordinal the read's `AS OF SYSTEM TIME` cut reads at,
    /// `None` for a current read. Only a read of a live clone maps it to an
    /// LSN (T_lsn), through this node's WAL time anchors. A read of any other
    /// collection never consults the anchors, so a historical read of
    /// versions that predate them (a restored backup's) is answered from the
    /// versions themselves.
    pub as_of_ordinal: Option<i64>,
}

/// Outcome of attempting to resolve a clone read for one task.
pub enum ResolveOutcome {
    /// The query time predates the clone's creation — return empty + note.
    PreDatesClone(ClonePredicatesNote),
    /// `target_task` plus every source-side task the chain walk produced.
    Augmented {
        /// Boxed: `PhysicalTask` embeds `PhysicalPlan`, the crate's largest
        /// enum, which inline blows this variant's size far past
        /// `PreDatesClone`'s.
        target_task: Box<PhysicalTask>,
        source_tasks: Vec<PhysicalTask>,
        /// Collection key for tombstone lookups, e.g. `"1/users"`.
        target_collection_key: String,
        /// Clone predation note, `None` unless `T_lsn < clone_created_at`.
        note: Option<ClonePredicatesNote>,
    },
}

/// Attempt to resolve `task` against a cloned collection.
///
/// Returns `None` when the collection has no clone origin (fast path: zero
/// overhead). Returns `Some(ResolveOutcome)` when resolution is required.
pub async fn resolve_read(
    state: &SharedState,
    task: PhysicalTask,
    tenant_id: TenantId,
    params: &CloneReadParams,
) -> crate::Result<Option<ResolveOutcome>> {
    let db_id = task.database_id;

    // Walk all collections referenced anywhere in the plan (left/right join
    // sides, nested inputs, subqueries, set ops, prefilters) so a live clone
    // joined on a non-left side never bypasses clone resolution.
    let mut first = None;
    for raw_coll in collect_plan_collections(&task.plan) {
        // A plan names a collection qualified and an array bare.
        let coll_name = nodedb_types::CollectionKey::from_relation_name(db_id, raw_coll)?.name();
        if let Some(live) = live_clone(state, db_id, tenant_id, coll_name, "get_collection")? {
            first = Some(ChainLevel {
                db_id,
                coll_name: coll_name.to_string(),
                live,
            });
            break;
        }
    }
    let Some(first) = first else {
        return Ok(None);
    };
    let coll_name = first.coll_name.clone();

    // UNION DISTINCT/INTERSECT/EXCEPT dedup/subtract this task's response
    // against siblings' by exact row match — unsound without proven parity.
    if !matches!(task.post_set_op, PostSetOp::None) {
        return Err(crate::Error::PlanError {
            detail: format!(
                "a set operation over '{coll_name}' cannot be read through an unmaterialized \
                 clone; run ALTER DATABASE <clone> MATERIALIZE first"
            ),
        });
    }

    // T_lsn: the highest LSN committed by the `AS OF` time, and a time before
    // the oldest retained anchor is refused. Without one, the WAL frontier.
    let query_lsn = match params.as_of_ordinal {
        Some(ordinal) => state.ordinal_to_lsn(ordinal)?,
        None => state.wal.next_lsn(),
    };

    // Bitemporal correctness: check if T_lsn < clone_created_at.
    if query_lsn < first.live.origin.clone_created_at {
        return Ok(Some(ResolveOutcome::PreDatesClone(
            ClonePredicatesNote::new(query_lsn, first.live.origin.clone_created_at),
        )));
    }

    let source_tasks = walk_clone_chain(state, &task, tenant_id, query_lsn, first).await?;
    let target_collection_key =
        crate::control::planner::sql_plan_convert::convert::db_qualified(db_id, &coll_name);

    Ok(Some(ResolveOutcome::Augmented {
        target_task: Box::new(task),
        source_tasks,
        target_collection_key,
        note: None,
    }))
}

/// Whether `task` reads a collection through a clone that is not yet
/// materialized. Such a read merges target and source rows, so it takes the
/// clone read path and never streams.
pub fn reads_live_clone(state: &SharedState, task: &PhysicalTask) -> crate::Result<bool> {
    let db_id = task.database_id;
    for raw_coll in collect_plan_collections(&task.plan) {
        let coll_name = nodedb_types::CollectionKey::from_relation_name(db_id, raw_coll)?.name();
        if live_clone(state, db_id, task.tenant_id, coll_name, "get_collection")?.is_some() {
            return Ok(true);
        }
    }
    Ok(false)
}

/// A clone collection that is not yet materialized.
struct LiveClone {
    origin: CloneOrigin,
    bitemporal: bool,
}

/// One level of the clone chain: the clone a rewrite reads through.
struct ChainLevel {
    db_id: DatabaseId,
    coll_name: String,
    live: LiveClone,
}

/// The collection `name` as a clone that is not yet materialized. `None`
/// for a missing collection, a collection that is no clone, and a
/// materialized clone. `lookup` names the lookup in a catalog error.
fn live_clone(
    state: &SharedState,
    db_id: DatabaseId,
    tenant_id: TenantId,
    name: &str,
    lookup: &str,
) -> crate::Result<Option<LiveClone>> {
    let desc = state
        .credentials
        .catalog()
        .get_collection(db_id, tenant_id.as_u64(), name)
        .map_err(|e| crate::Error::Storage {
            engine: "catalog".into(),
            detail: format!("clone resolver: {lookup} failed: {e}"),
        })?;
    let Some(desc) = desc else {
        return Ok(None);
    };
    // A materialized clone holds all its data itself.
    match desc.clone_status {
        CloneStatus::Materialized => return Ok(None),
        CloneStatus::Shadowed | CloneStatus::Materializing { .. } => {}
    }
    let bitemporal = desc.bitemporal;
    Ok(desc
        .cloned_from
        .map(|origin| LiveClone { origin, bitemporal }))
}

/// Walk source-side tasks up the clone chain until `cloned_from = None` or
/// `Materialized`. `MAX_CLONE_DEPTH` bounds the chain at create time; the
/// walk still caps at 8 levels as a guard against catalog corruption.
async fn walk_clone_chain(
    state: &SharedState,
    task: &PhysicalTask,
    tenant_id: TenantId,
    query_lsn: Lsn,
    first: ChainLevel,
) -> crate::Result<Vec<PhysicalTask>> {
    const MAX_WALK: u32 = 8;
    let mut source_tasks: Vec<PhysicalTask> = Vec::new();
    // Template for the next rewrite. After each level it holds the tasks
    // pushed, so the next level rewrites the correct per-level qualified name
    // rather than the original target task.
    let mut prev_level_tasks: Vec<PhysicalTask> = vec![task.clone()];
    let mut level = first;
    for iter in 0..MAX_WALK {
        let this_level_tasks =
            rewrite_level(state, &prev_level_tasks, &level, tenant_id, query_lsn).await?;

        // The walk continues while the source is itself a live clone.
        let src_db_id = level.live.origin.source_database;
        let src_coll_name = level.live.origin.source_collection.clone();
        let Some(ancestor) = live_clone(
            state,
            src_db_id,
            tenant_id,
            &src_coll_name,
            "ancestor get_collection",
        )?
        else {
            source_tasks.extend(this_level_tasks);
            break;
        };
        if iter + 1 == MAX_WALK {
            source_tasks.extend(this_level_tasks);
            break;
        }
        source_tasks.extend(this_level_tasks.iter().cloned());
        prev_level_tasks = this_level_tasks;
        level = ChainLevel {
            db_id: src_db_id,
            coll_name: src_coll_name,
            live: ancestor,
        };
    }
    Ok(source_tasks)
}

/// Rewrite each task of the previous level into a task on this level's
/// source collection.
async fn rewrite_level(
    state: &SharedState,
    prev_level_tasks: &[PhysicalTask],
    level: &ChainLevel,
    tenant_id: TenantId,
    query_lsn: Lsn,
) -> crate::Result<Vec<PhysicalTask>> {
    let origin = &level.live.origin;
    let src_db_id = origin.source_database;
    let src_coll_name = origin.source_collection.as_str();
    // Effective source LSN: min(T_lsn, as_of_lsn), as wall-ms for the engine.
    let effective_source_lsn = if query_lsn > origin.as_of_lsn {
        origin.as_of_lsn
    } else {
        query_lsn
    };
    let effective_source_ms = crate::control::clone::lsn_resolve::source_as_of_ms(
        state,
        level.live.bitemporal,
        effective_source_lsn,
    );

    let mut tasks: Vec<PhysicalTask> = Vec::new();
    for level_task in prev_level_tasks {
        // An unsupported read shape over the cloned collection returns an
        // error here, not `NoSourceTask` — it propagates to the client
        // instead of quietly producing a target-only answer.
        let rewritten = rewrite_plan_for_source(super::rewrite::RewriteForSourceParams {
            plan: &level_task.plan,
            target_db_id: level.db_id,
            source_db_id: src_db_id,
            tenant_id,
            target_coll: &level.coll_name,
            source_coll: src_coll_name,
            effective_source_ms,
            kv_surrogate_ceiling: origin.kv_surrogate_ceiling,
            state,
        })
        .await?;
        let SourceRewrite::Task(source_plan) = rewritten else {
            continue;
        };
        tasks.push(PhysicalTask {
            tenant_id,
            vshard_id: nodedb_types::CollectionKey::from_bare(src_db_id, src_coll_name).vshard(),
            database_id: src_db_id,
            plan: *source_plan,
            post_set_op: PostSetOp::None,
            txn_id: None,
        });
    }
    Ok(tasks)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bridge::dispatch::Dispatcher;
    use crate::control::security::catalog::StoredCollection;
    use crate::wal::WalManager;
    use nodedb_physical::physical_plan::{PhysicalPlan, QueryOp};
    use nodedb_types::QualifiedCollection;

    #[tokio::test]
    async fn right_side_join_of_live_clone_is_detected_and_refused() {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = std::sync::Arc::new(
            WalManager::open_for_testing(&dir.path().join("clone-join.wal")).expect("wal"),
        );
        let (dispatcher, _sides) = Dispatcher::new(1, 4);
        let state = SharedState::new(dispatcher, wal).expect("state");

        let db_id = DatabaseId::new(2);
        let tenant_id = TenantId::new(1);
        let mut plain_left = StoredCollection::stamped_for_test(1, "orders", "alice");
        plain_left.database_id = db_id;
        state
            .credentials
            .catalog()
            .put_collection(db_id, &plain_left)
            .expect("put plain_left");

        let mut cloned_right = StoredCollection::stamped_for_test(1, "users_clone", "alice");
        cloned_right.database_id = db_id;
        cloned_right.cloned_from = Some(CloneOrigin {
            source_database: DatabaseId::new(1),
            source_collection: "users".into(),
            as_of_lsn: Lsn::new(10),
            clone_created_at: Lsn::new(0),
            kv_surrogate_ceiling: None,
        });
        cloned_right.clone_status = CloneStatus::Shadowed;
        state
            .credentials
            .catalog()
            .put_collection(db_id, &cloned_right)
            .expect("put cloned_right");

        let plan = PhysicalPlan::Query(QueryOp::HashJoin {
            left_collection: QualifiedCollection::new(db_id, "orders"),
            right_collection: QualifiedCollection::new(db_id, "users_clone"),
            left_alias: None,
            right_alias: None,
            on: vec![("user_id".into(), "id".into())],
            join_type: "inner".into(),
            limit: 0,
            projection: Vec::new(),
            computed_projection: Vec::new(),
            join_filters: Vec::new(),
            post_filters: Vec::new(),
            left_input: None,
            right_input: None,
            left_bitmap: None,
            right_bitmap: None,
            left_rls_filters: Vec::new(),
            right_rls_filters: Vec::new(),
            left_scan_filters: Vec::new(),
            right_scan_filters: Vec::new(),
        });
        let task = PhysicalTask {
            tenant_id,
            vshard_id: crate::types::VShardId::new(0),
            database_id: db_id,
            plan,
            post_set_op: PostSetOp::None,
            txn_id: None,
        };

        assert!(
            reads_live_clone(&state, &task).expect("reads_live_clone"),
            "join with live clone on the right side must be flagged"
        );
        let err = resolve_read(
            &state,
            task,
            tenant_id,
            &CloneReadParams {
                as_of_ordinal: None,
            },
        )
        .await
        .err()
        .expect("join reading right-side live clone must refuse instead of passthrough");
        assert!(matches!(err, crate::Error::PlanError { .. }), "{err:?}");
    }
}
