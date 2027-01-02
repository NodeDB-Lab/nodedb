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
            input_rows: Default::default(),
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
#[path = "row_tail_tests.rs"]
mod tests;
