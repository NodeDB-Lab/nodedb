// SPDX-License-Identifier: BUSL-1.1

//! The KV scan conversion.
//!
//! A KV scan applies filters, computed columns, a sort and a row count on its
//! owning core. It has no slot for an OFFSET, DISTINCT or window function. A
//! scan that carries one reads every row, and a `PostProcess` tail applies
//! the whole relational tail once over those rows.

use nodedb_physical::physical_plan::{KvOp, PhysicalPlan, QueryOp, SortKeySpec};
use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};
use nodedb_types::{QualifiedCollection, SystemTimeScope};

use crate::types::{DatabaseId, TenantId, VShardId};

/// The parts of one SQL scan of a KV collection.
pub(super) struct KvScanArgs {
    pub collection: QualifiedCollection,
    pub vshard: VShardId,
    pub tenant_id: TenantId,
    pub database_id: DatabaseId,
    pub filters: Vec<u8>,
    /// Output names for a tail, computed and window aliases included.
    pub tail_projection: Vec<String>,
    pub computed_columns: Vec<u8>,
    pub window_functions: Vec<u8>,
    pub sort_keys: Vec<SortKeySpec>,
    pub limit: Option<usize>,
    pub offset: usize,
    pub distinct: bool,
    pub system_time: SystemTimeScope,
}

/// The task that answers a SQL scan of a KV collection.
pub(super) fn kv_scan_task(args: KvScanArgs) -> PhysicalTask {
    let KvScanArgs {
        collection,
        vshard,
        tenant_id,
        database_id,
        filters,
        tail_projection,
        computed_columns,
        window_functions,
        sort_keys,
        limit,
        offset,
        distinct,
        system_time,
    } = args;

    let needs_tail = offset != 0 || distinct || !window_functions.is_empty();
    if !needs_tail {
        return PhysicalTask {
            tenant_id,
            vshard_id: vshard,
            database_id,
            plan: kv_scan(
                collection,
                filters,
                computed_columns,
                sort_keys,
                limit,
                system_time,
            ),
            post_set_op: PostSetOp::None,
            txn_id: None,
        };
    }

    // The scan reads every row that passes its filters. The tail evaluates
    // computed columns and windows, then sorts, skips, dedupes and cuts.
    let leaf = kv_scan(
        collection,
        filters,
        Vec::new(),
        Vec::new(),
        None,
        system_time,
    );
    PhysicalTask {
        tenant_id,
        // The tail runs on the coordinator over the rows its body reads.
        vshard_id: nodedb_types::CollectionKey::from_bare(database_id, "").vshard(),
        database_id,
        plan: PhysicalPlan::Query(QueryOp::PostProcess {
            input: Box::new(leaf),
            filters: Vec::new(),
            projection: tail_projection,
            computed_columns,
            window_functions,
            sort_keys,
            limit,
            offset,
            distinct,
        }),
        post_set_op: PostSetOp::None,
        txn_id: None,
    }
}

/// One plain KV scan. `limit` of `None` reads every row.
fn kv_scan(
    collection: QualifiedCollection,
    filters: Vec<u8>,
    computed_columns: Vec<u8>,
    sort_keys: Vec<SortKeySpec>,
    limit: Option<usize>,
    system_time: SystemTimeScope,
) -> PhysicalPlan {
    PhysicalPlan::Kv(KvOp::Scan {
        collection,
        cursor: Vec::new(),
        count: limit.unwrap_or(usize::MAX),
        filters,
        // A kv scan emits the full row. The clone-source merge keys tombstone
        // suppression on the row key. The response shaper projects by output
        // schema. Computed columns evaluate per row on the Data Plane.
        projection: Vec::new(),
        computed_columns,
        match_pattern: None,
        sort_keys,
        // Original SQL planner output never carries a clone ceiling.
        // The clone resolver sets it when it delegates to the source.
        surrogate_ceiling: None,
        system_time,
        sync_envelopes: false,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(offset: usize, distinct: bool, window_functions: Vec<u8>) -> KvScanArgs {
        let database_id = DatabaseId::DEFAULT;
        KvScanArgs {
            collection: QualifiedCollection::new(database_id, "kv"),
            vshard: nodedb_types::CollectionKey::from_bare(database_id, "kv").vshard(),
            tenant_id: TenantId::new(1),
            database_id,
            filters: Vec::new(),
            tail_projection: vec!["key".into(), "v".into()],
            computed_columns: Vec::new(),
            window_functions,
            sort_keys: Vec::new(),
            limit: Some(3),
            offset,
            distinct,
            system_time: SystemTimeScope::Current,
        }
    }

    #[test]
    fn a_plain_scan_keeps_its_count_on_the_core() {
        let task = kv_scan_task(args(0, false, Vec::new()));
        match task.plan {
            PhysicalPlan::Kv(KvOp::Scan { count, .. }) => assert_eq!(count, 3),
            other => panic!("expected a kv scan, got {other:?}"),
        }
    }

    #[test]
    fn an_offset_reads_every_row_under_a_tail() {
        let task = kv_scan_task(args(2, false, Vec::new()));
        let PhysicalPlan::Query(QueryOp::PostProcess {
            input,
            limit,
            offset,
            ..
        }) = task.plan
        else {
            panic!("expected a post-process tail");
        };
        assert_eq!((limit, offset), (Some(3), 2));
        match *input {
            PhysicalPlan::Kv(KvOp::Scan {
                count, sort_keys, ..
            }) => {
                assert_eq!(count, usize::MAX);
                assert!(sort_keys.is_empty());
            }
            other => panic!("expected a kv scan body, got {other:?}"),
        }
    }

    #[test]
    fn distinct_reads_every_row_under_a_tail() {
        let task = kv_scan_task(args(0, true, Vec::new()));
        assert!(matches!(
            task.plan,
            PhysicalPlan::Query(QueryOp::PostProcess { distinct: true, .. })
        ));
    }
}
