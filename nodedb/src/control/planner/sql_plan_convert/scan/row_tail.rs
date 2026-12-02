// SPDX-License-Identifier: BUSL-1.1

//! The relational tail of a scan whose leaf cannot hold all of it.
//!
//! A KV, columnar, timeseries or spatial scan leaf applies filters, computed
//! columns, a sort and a row count on the core that runs it. It has no slot
//! for an OFFSET, DISTINCT or window function. A scan that carries one reads
//! every row that passes its filters. A `PostProcess` tail gathers those rows
//! from every core once, then applies the whole relational tail over them.

use nodedb_physical::physical_plan::{PhysicalPlan, QueryOp, SortKeySpec};
use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};

use crate::types::{DatabaseId, TenantId, VShardId};

/// The work a scan leaf applies on the core that runs it.
pub(super) struct LeafCut {
    /// Stored columns the leaf emits. Empty emits every column.
    pub projection: Vec<String>,
    pub computed_columns: Vec<u8>,
    pub sort_keys: Vec<SortKeySpec>,
    /// `None` reads every row that passes the filters.
    pub limit: Option<usize>,
}

/// The relational tail of one SQL scan.
pub(super) struct ScanTail {
    pub vshard: VShardId,
    pub tenant_id: TenantId,
    pub database_id: DatabaseId,
    /// Stored columns the leaf emits when it holds the whole tail.
    pub projection: Vec<String>,
    /// Output names for a tail, computed and window aliases included.
    pub tail_projection: Vec<String>,
    pub computed_columns: Vec<u8>,
    pub window_functions: Vec<u8>,
    pub sort_keys: Vec<SortKeySpec>,
    pub limit: Option<usize>,
    pub offset: usize,
    pub distinct: bool,
}

/// The task that answers a SQL scan. `build_leaf` builds the engine's scan
/// leaf from the work that leaf takes.
pub(super) fn scan_task(
    tail: ScanTail,
    build_leaf: impl FnOnce(LeafCut) -> PhysicalPlan,
) -> PhysicalTask {
    let ScanTail {
        vshard,
        tenant_id,
        database_id,
        projection,
        tail_projection,
        computed_columns,
        window_functions,
        sort_keys,
        limit,
        offset,
        distinct,
    } = tail;

    let needs_tail = offset != 0 || distinct || !window_functions.is_empty();
    if !needs_tail {
        return PhysicalTask {
            tenant_id,
            vshard_id: vshard,
            database_id,
            plan: build_leaf(LeafCut {
                projection,
                computed_columns,
                sort_keys,
                limit,
            }),
            post_set_op: PostSetOp::None,
            txn_id: None,
        };
    }

    // The leaf reads every column of every row that passes its filters. The
    // tail evaluates computed columns and windows, then sorts, dedupes,
    // skips and cuts.
    let leaf = build_leaf(LeafCut {
        projection: Vec::new(),
        computed_columns: Vec::new(),
        sort_keys: Vec::new(),
        limit: None,
    });
    PhysicalTask {
        tenant_id,
        // The tail runs on the coordinator over the rows its body reads.
        vshard_id: nodedb_types::CollectionKey::from_bare(database_id, "").vshard(),
        database_id,
        plan: PhysicalPlan::Query(QueryOp::PostProcess {
            // A leaf that runs on every core gathers once under the tail.
            input: Box::new(super::super::body::gather_if_sharded(leaf)),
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

#[cfg(test)]
mod tests {
    use nodedb_physical::physical_plan::{ColumnarOp, ExchangeMode, ExchangeOp, KvOp};
    use nodedb_types::{QualifiedCollection, SystemTimeScope};

    use super::super::scan_leaf::{columnar_leaf, kv_leaf};
    use super::*;

    fn tail(offset: usize, distinct: bool, window_functions: Vec<u8>) -> ScanTail {
        let database_id = DatabaseId::DEFAULT;
        ScanTail {
            vshard: nodedb_types::CollectionKey::from_bare(database_id, "c").vshard(),
            tenant_id: TenantId::new(1),
            database_id,
            projection: vec!["v".into()],
            tail_projection: vec!["key".into(), "v".into()],
            computed_columns: Vec::new(),
            window_functions,
            sort_keys: Vec::new(),
            limit: Some(3),
            offset,
            distinct,
        }
    }

    fn collection() -> QualifiedCollection {
        QualifiedCollection::new(DatabaseId::DEFAULT, "c")
    }

    fn kv_task(tail: ScanTail) -> PhysicalTask {
        scan_task(tail, |cut| {
            kv_leaf(collection(), Vec::new(), SystemTimeScope::Current, cut)
        })
    }

    fn columnar_task(tail: ScanTail) -> PhysicalTask {
        scan_task(tail, |cut| {
            columnar_leaf(
                collection(),
                Vec::new(),
                SystemTimeScope::Current,
                None,
                cut,
            )
        })
    }

    #[test]
    fn a_plain_scan_keeps_its_count_on_the_core() {
        match kv_task(tail(0, false, Vec::new())).plan {
            PhysicalPlan::Kv(KvOp::Scan { count, .. }) => assert_eq!(count, 3),
            other => panic!("expected a kv scan, got {other:?}"),
        }
        match columnar_task(tail(0, false, Vec::new())).plan {
            PhysicalPlan::Columnar(ColumnarOp::Scan {
                limit, projection, ..
            }) => {
                assert_eq!(limit, 3);
                assert_eq!(projection, vec!["v".to_string()]);
            }
            other => panic!("expected a columnar scan, got {other:?}"),
        }
    }

    #[test]
    fn an_offset_reads_every_kv_row_under_a_tail() {
        let PhysicalPlan::Query(QueryOp::PostProcess {
            input,
            limit,
            offset,
            ..
        }) = kv_task(tail(2, false, Vec::new())).plan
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
    fn distinct_gathers_every_columnar_row_once_under_a_tail() {
        let PhysicalPlan::Query(QueryOp::PostProcess {
            input, distinct, ..
        }) = columnar_task(tail(0, true, Vec::new())).plan
        else {
            panic!("expected a post-process tail");
        };
        assert!(distinct);
        let PhysicalPlan::Query(QueryOp::Exchange(ExchangeOp { child, mode })) = *input else {
            panic!("expected the columnar body under a gather");
        };
        assert!(matches!(
            mode,
            ExchangeMode::Gather {
                as_aggregate: false
            }
        ));
        match *child {
            PhysicalPlan::Columnar(ColumnarOp::Scan {
                limit,
                projection,
                sort_keys,
                ..
            }) => {
                assert_eq!(limit, usize::MAX);
                assert!(projection.is_empty());
                assert!(sort_keys.is_empty());
            }
            other => panic!("expected a columnar scan body, got {other:?}"),
        }
    }

    #[test]
    fn a_window_function_reads_under_a_tail() {
        let task = columnar_task(tail(0, false, vec![0x90]));
        assert!(matches!(
            task.plan,
            PhysicalPlan::Query(QueryOp::PostProcess { .. })
        ));
    }
}
