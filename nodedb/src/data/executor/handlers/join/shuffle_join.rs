// SPDX-License-Identifier: BUSL-1.1

//! Node-local consumer entry point for cross-node shuffle joins.
//!
//! Per the "receive-to-spill, then local grace join" design (D1), a distributed
//! shuffle join stages each side's rows to a LOCAL scratch file on the consumer
//! node, then runs the EXISTING grace-hash join over those local files. This
//! module is the node-local half: it takes two already-staged frame files (a
//! build/right file and a probe/left file), wraps each in a
//! [`RowSource::ShuffleStream`], and drives the SAME generalized grace machinery
//! the local-join path uses ([`CoreLoop::drive_grace_build`] +
//! [`CoreLoop::finish_grace_join`]). No build/probe logic is duplicated.
//!
//! The transport → staging wiring (writing those files from the shuffle inbox,
//! see `crate::control::server::shuffle`) and the cross-node end-to-end test
//! live in SEPARATE units. This module is validated node-locally by writing
//! staged files directly (see the in-file tests) — it never touches the shuffle
//! transport, the inbox, or `nodedb-cluster`.
//!
//! ## Staged-file format
//!
//! Each staged file is a sequence of `[u32 LE len][row-bytes]` frames, ONE join
//! row per frame, each row a single msgpack document with the SAME per-row byte
//! shape `scan_collection_for_each` yields. This is exactly the framing
//! [`super::spill::SpillPartitionWriter`] produces and
//! [`super::grace_repartition::FrameStreamReader`] consumes, so the staged-row
//! read path is byte-identical to the grace spill-read path.

use std::path::PathBuf;

use super::grace_drive::GraceSources;
use super::grace_partitioner::GraceSpec;
use super::params::JoinParams;
use super::row_source::RowSource;
use crate::bridge::envelope::Response;
use crate::data::executor::core_loop::CoreLoop;

/// Immutable inputs to a node-local shuffle-join completion: the two staged
/// frame files (build/right and probe/left) plus the collection/alias names used
/// to qualify emitted columns.
///
/// Bundled into one struct so [`CoreLoop::execute_shuffle_join`] stays within the
/// argument-count limit. The `*_qualifier` fields are the prefixes the grace
/// emission code uses to namespace columns from each side (the same role
/// `probe_collection` / `index_collection` play on the local path).
pub(in crate::data::executor) struct ShuffleJoinInputs {
    /// Staged file holding the BUILD (right) side rows.
    pub build_path: PathBuf,
    /// Staged file holding the PROBE (left) side rows.
    pub probe_path: PathBuf,
    /// Column qualifier for probe-side (left) columns.
    pub probe_qualifier: String,
    /// Column qualifier for build-side (right/index) columns.
    pub index_qualifier: String,
}

impl CoreLoop {
    /// Run a cross-node shuffle join's node-local half: drive the grace-hash
    /// join over two LOCAL staged frame files.
    ///
    /// Both sides are fed as [`RowSource::ShuffleStream`] over the staged files
    /// in `inputs`; the SAME [`CoreLoop::finish_grace_join`] tail the local path
    /// uses then drives the build + probe and produces the final response — so
    /// the output is byte-identical to the equivalent local grace join of the
    /// same rows.
    ///
    /// Returns the same `Response` shape every grace-join path returns:
    /// - the encoded join rows on success;
    /// - a deterministic `ResourcesExhausted` for an over-budget skew error or a
    ///   no-LIMIT output past the byte budget.
    /// - `Internal` for any other driver/encode error.
    ///
    /// Cross / keyless joins are NOT handled here (the same declared deferral the
    /// local path carries): a cartesian product cannot be hash-partitioned by
    /// key, and the streamed-probe path needs join keys to build an index. The
    /// caller MUST only route equi-joins through this entry point; a keyless
    /// `join.on` surfaces a deterministic `Internal` error rather than silently
    /// producing wrong results.
    pub(in crate::data::executor) fn execute_shuffle_join(
        &self,
        join: &JoinParams<'_>,
        inputs: ShuffleJoinInputs,
        budget: usize,
    ) -> Response {
        // Probe-side (left) and build-side (right) join-key field names. Same
        // extraction as the local path's `try_grace_hash_join`.
        let probe_keys: Vec<&str> = join.on.iter().map(|(l, _)| l.as_str()).collect();
        let build_keys: Vec<&str> = join.on.iter().map(|(_, r)| r.as_str()).collect();

        // Cross / keyless join: not handled here (declared deferral, identical to
        // the local path). The caller routes only equi-joins through this entry;
        // a keyless `on` is a routing bug, so surface it loudly rather than
        // hash-partitioning a cartesian product (which would be wrong).
        // `NOT IN`, a correlated `NOT IN` and a scalar left join need
        // whole-build-side facts no partition holds, so the planner never
        // shuffles them: reaching here is a routing bug too.
        if super::hash::reads_whole_build_side(join.join_type)
            || build_keys.is_empty()
            || probe_keys.is_empty()
        {
            return self.response_error(
                join.task,
                crate::bridge::envelope::ErrorCode::Internal {
                    detail: "shuffle join requires equi-join keys; cross/keyless join must not be \
                             routed to the shuffle-join consumer"
                        .into(),
                },
            );
        }

        // The same row limit the local path probes with. A probe with no row
        // limit charges each emitted row to the byte budget instead.
        let spec = GraceSpec {
            build_keys: &build_keys,
            probe_keys: &probe_keys,
            join_type: join.join_type,
            limit: join.probe_limit(),
            probe_collection: &inputs.probe_qualifier,
            index_collection: &inputs.index_qualifier,
            // Matches the local path: emit unmatched build-side rows for
            // RIGHT/FULL (no broadcast de-duplication here).
            emit_unmatched_right: true,
        };

        let sources = GraceSources {
            build: RowSource::ShuffleStream {
                path: inputs.build_path,
            },
            probe: RowSource::ShuffleStream {
                path: inputs.probe_path,
            },
        };

        let unique_join_id = join.task.request_id().as_u64();
        self.finish_grace_join(join, sources, &spec, budget, unique_join_id)
    }
}

#[cfg(test)]
#[path = "shuffle_join_tests.rs"]
mod tests;
