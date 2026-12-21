// SPDX-License-Identifier: BUSL-1.1

//! Sorted-index reads outside a transaction, at their system-time scope.
//!
//! A read with no cut (`Current`, `AllVersions`) answers from the tree
//! registered on this core, which ranks the newest version of every row. A
//! read at a cut (`AsOf`, `Pinned`) answers from a tree built from the rows
//! visible at the cut, so it ranks exactly the rows a point read at that cut
//! sees. Expiry and time windows are judged at the cut's wall time.

use tracing::debug;

use nodedb_physical::physical_plan::{KvOp, SortedIndexRead};

use super::sorted::KvSortedIndexRangeParams;
use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::task::ExecutionTask;
use crate::engine::kv::KvEngine;
use crate::engine::kv::sorted_index::SortedIndex;

/// One sorted-index read at the ordinal `at`.
struct SortedReadAt<'a> {
    did: u64,
    tid: u64,
    index_name: &'a str,
    read: SortedIndexRead,
    at: i64,
}

impl CoreLoop {
    /// Answer the sorted-index read `op` at its system-time scope. `op` is
    /// one of `SortedIndexRank`, `SortedIndexTopK`, `SortedIndexRange`,
    /// `SortedIndexCount`, `SortedIndexScore`.
    pub(super) fn dispatch_kv_sorted_read(
        &self,
        task: &ExecutionTask,
        did: u64,
        tid: u64,
        op: &KvOp,
    ) -> Response {
        let (index_name, read, system_time) = match op {
            KvOp::SortedIndexRank {
                index_name,
                primary_key,
                system_time,
            } => (
                index_name,
                SortedIndexRead::Rank {
                    primary_key: primary_key.clone(),
                },
                system_time,
            ),
            KvOp::SortedIndexTopK {
                index_name,
                k,
                system_time,
            } => (index_name, SortedIndexRead::TopK { k: *k }, system_time),
            KvOp::SortedIndexRange {
                index_name,
                score_min,
                score_max,
                system_time,
            } => (
                index_name,
                SortedIndexRead::Range {
                    score_min: score_min.clone(),
                    score_max: score_max.clone(),
                },
                system_time,
            ),
            KvOp::SortedIndexCount {
                index_name,
                system_time,
            } => (index_name, SortedIndexRead::Count, system_time),
            KvOp::SortedIndexScore {
                index_name,
                primary_key,
                system_time,
            } => (
                index_name,
                SortedIndexRead::Score {
                    primary_key: primary_key.clone(),
                },
                system_time,
            ),
            _ => {
                return self.response_error(
                    task,
                    ErrorCode::Internal {
                        detail: "a KV op that is no sorted-index read reached the sorted-index \
                                 read dispatch"
                            .into(),
                    },
                );
            }
        };
        match system_time.as_of_ordinal() {
            Some(at) => self.sorted_read_at(
                task,
                SortedReadAt {
                    did,
                    tid,
                    index_name,
                    read,
                    at,
                },
            ),
            None => self.sorted_read_current(task, did, tid, index_name, read),
        }
    }

    /// Answer `read` from the tree registered on this core.
    fn sorted_read_current(
        &self,
        task: &ExecutionTask,
        did: u64,
        tid: u64,
        index_name: &str,
        read: SortedIndexRead,
    ) -> Response {
        match read {
            SortedIndexRead::Rank { primary_key } => {
                self.execute_kv_sorted_index_rank(task, did, tid, index_name, &primary_key)
            }
            SortedIndexRead::TopK { k } => {
                self.execute_kv_sorted_index_top_k(task, did, tid, index_name, k)
            }
            SortedIndexRead::Range {
                score_min,
                score_max,
            } => self.execute_kv_sorted_index_range(
                task,
                KvSortedIndexRangeParams {
                    did,
                    tid,
                    index_name,
                    score_min: score_min.as_deref(),
                    score_max: score_max.as_deref(),
                },
            ),
            SortedIndexRead::Count => {
                self.execute_kv_sorted_index_count(task, did, tid, index_name)
            }
            SortedIndexRead::Score { primary_key } => {
                self.execute_kv_sorted_index_score(task, did, tid, index_name, &primary_key)
            }
        }
    }

    /// Answer a read at ordinal `at` from a tree built from the rows of the
    /// index's collection visible at `at`. `NotFound` when no index of that
    /// name is registered.
    fn sorted_read_at(&self, task: &ExecutionTask, params: SortedReadAt<'_>) -> Response {
        let SortedReadAt {
            did,
            tid,
            index_name,
            read,
            at,
        } = params;
        debug!(core = self.core_id, %index_name, at, "kv sorted index read at a cut");
        let Some(def) = self.kv_engine.sorted_index_def(did, tid, index_name) else {
            return self.response_error(task, ErrorCode::NotFound);
        };
        let rows = self
            .kv_engine
            .collection_rows_at(did, tid, &def.collection, at);
        let (index, _) = SortedIndex::build(def.clone(), rows.into_iter());
        let wall_ms = KvEngine::cut_wall_ms(at);
        match read {
            SortedIndexRead::Rank { primary_key } => {
                self.sorted_rank_response(task, index.rank(&primary_key, wall_ms))
            }
            SortedIndexRead::TopK { k } => self.sorted_rows_response(task, index.top_k(k, wall_ms)),
            SortedIndexRead::Range {
                score_min,
                score_max,
            } => self.sorted_rows_response(
                task,
                index.range(score_min.as_deref(), score_max.as_deref(), wall_ms),
            ),
            SortedIndexRead::Count => self.sorted_count_response(task, index.count(wall_ms)),
            SortedIndexRead::Score { primary_key } => {
                self.sorted_score_response(task, index.score(&primary_key))
            }
        }
    }
}

#[cfg(test)]
#[path = "sorted_at_tests.rs"]
mod tests;
