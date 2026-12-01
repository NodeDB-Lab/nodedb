// SPDX-License-Identifier: BUSL-1.1

//! Streaming partition-spiller for the grace-hash join.
//!
//! Where [`super::grace_partitioner::grace_join_in_memory`] takes OWNED Vecs of
//! every row (whole build + probe side in RAM at once), this module bounds
//! memory: rows are fed ONE AT A TIME via [`PartitionedSpiller::push_build`] /
//! [`PartitionedSpiller::push_probe`], and the moment a partition's in-memory
//! buffer exceeds `per_partition_budget` it is drained to a
//! [`SpillPartitionWriter`] on disk. From that point the partition's rows live
//! on NVMe, never in RAM, so the full build/probe side is NEVER all resident.
//!
//! `finish_and_probe` processes each partition through a work queue, holding ONE
//! partition resident at a time — so its size bound is the FULL per-query
//! materialization budget (`materialize_cap`), NOT the push-time
//! `per_partition_budget` spill threshold. A partition whose build side FITS
//! `materialize_cap` is materialized (streamed back from its spill file, or taken
//! from RAM), indexed via [`HashIndex`], and probed. A partition whose build side
//! EXCEEDS `materialize_cap` (join-key skew) is
//! RE-PARTITIONED instead of materialized: its spill file is stream-read frame-
//! by-frame and re-hashed with a fresh seed into sub-partitions (see
//! [`super::grace_repartition`]), which are processed recursively. A genuinely
//! unsplittable partition (identical-key skew) hits a depth cap and returns a
//! deterministic [`crate::Error::MemoryExhausted`] — it NEVER materializes an
//! oversized partition, so the spill path can never OOM. Results are unioned and
//! the GLOBAL `limit` is applied ONCE at the end — identical to the in-memory
//! reference.
//!
//! ## Why partitioning is correct
//!
//! Identical reasoning to `grace_partitioner`: [`partition_hash`] hashes the
//! route key of the values [`HashIndex`] matches on, with a fixed seed, so
//! any pair that *could* match co-locates in one partition.
//! Cross / keyless joins are cartesian products and run as a single partition.
//!
//! ## Why the doc id is dropped
//!
//! Join output is produced by `merge_join_docs_binary`, which only ever reads
//! the VALUE bytes of each side — the `String` id is never emitted. Storing
//! `(String::new(), value)` therefore loses nothing and avoids framing the id
//! through every spill file.
//!
//! ## Spill backend
//!
//! [`SpillPartitionWriter`] writes through io_uring when a ring opens, else
//! through a buffered file. A partition past its budget always spills, so
//! the join keeps its memory bound on every platform and under ring limits.
//!
//! [`SpillPartitionWriter`]: super::spill::SpillPartitionWriter

use std::cell::Cell;
use std::path::PathBuf;

use super::grace_null_aware::NullAwareFacts;
use super::grace_partitioner::{GraceSpec, partition_hash};
use super::grace_repartition::{PartitionSource, repartition_side};
use super::grace_side::{SideState, for_each_source_row, push_row, side_source};
use super::hash::{HashIndex, NULL_AWARE_ANTI, ProbeParams, probe_hash_index};
use super::merge_join_docs_binary;
use crate::bridge::envelope::ErrorCode;
use crate::data::executor::deadline::DeadlineCheck;
use crate::data::executor::handlers::scan_budget::RowBudget;
use crate::data::executor::handlers::spill::SpillLease;

/// Maximum recursive re-partition depth before a skewed partition is declared
/// unsplittable.
///
/// Each re-partition level re-hashes with a fresh seed into [`SUB_P`] sub-
/// partitions. For DISTINCT keys this shrinks the largest sub-partition
/// geometrically (≈ by `SUB_P` per level), so even a build side many thousands
/// of times the budget fits within a few levels — 4 levels gives an effective
/// `SUB_P^4 = 16^4 = 65536`-way fan-out under the top-level P. The cap only ever
/// bites IDENTICAL-key skew (all rows the same join key), which is genuinely
/// unsplittable: there, the cap converts a would-be OOM into a deterministic
/// [`crate::Error::MemoryExhausted`].
const MAX_DEPTH: u32 = 4;

/// Number of sub-partitions produced per re-partition level. 16 keeps the fan-
/// out aggressive enough that distinct-key skew collapses in a handful of levels
/// while bounding the open-file/handle count per level (16 build + 16 probe
/// spill writers).
const SUB_P: usize = 16;

/// Streaming grace-hash partition spiller.
///
/// `!Send` — holds [`SpillPartitionWriter`]s, which wrap `!Send` / TPC-owned
/// io_uring writers. Lives entirely inside one Data-Plane core.
///
/// [`SpillPartitionWriter`]: super::spill::SpillPartitionWriter
// Consumed by `drive_grace_build` (build-side stream + over-budget spill).
pub(super) struct PartitionedSpiller {
    /// Number of partitions (P ≥ 1; forced to 1 for cross / keyless joins).
    partitions: usize,
    /// PUSH-TIME spill threshold: an in-memory partition buffer spills to disk
    /// once it exceeds this many bytes. `0` = never spill (pure in-memory path,
    /// e.g. for non-Linux or tiny inputs). `drive_grace_build` sets this to
    /// `budget / P` so the aggregate of ~P in-RAM buffers stays within the full
    /// query budget; the tests pass `1` to FORCE every partition to spill.
    per_partition_budget: usize,
    /// FINISH-TIME re-partition threshold: in `finish_and_probe` ONE partition
    /// is materialized at a time, so the materialization bound is the FULL
    /// per-query budget (≈ `max_scan_result_bytes`), NOT the per-partition spill
    /// threshold. A spilled partition whose materialized build side exceeds this
    /// is re-partitioned instead of materialized. `0` = unlimited (never
    /// re-partition), matching the `per_partition_budget == 0` path. Decoupling
    /// this from `per_partition_budget` is essential: with `per_partition_budget`
    /// at `budget / 64` (or `1` in tests) every partition would otherwise look
    /// oversized and re-partition to the depth cap even for well-distributed
    /// distinct keys that materialize fine.
    materialize_cap: usize,
    /// Directory spill files are written into.
    spill_dir: PathBuf,
    /// Build-side join-key fields (owned; passed directly to `partition_hash`).
    build_keys: Vec<String>,
    /// Probe-side join-key fields (owned; positionally aligned with build_keys).
    probe_keys: Vec<String>,
    /// Join type string (e.g. "inner", "left", "cross").
    join_type: String,
    /// Global output row limit; applied once after all partitions are probed.
    limit: usize,
    /// Collection/alias prefix for the probe (left) side columns.
    probe_collection: String,
    /// Collection/alias prefix for the index (right/build) side columns.
    index_collection: String,
    /// Whether unmatched build-side rows are emitted (right/full outer joins).
    emit_unmatched_right: bool,
    /// Whole-build-side facts for a null-aware anti join (`NOT IN`); `None`
    /// for every other join type. NULL-key build rows never reach a
    /// partition, and probe rows are filtered by these facts first.
    null_aware: Option<NullAwareFacts>,
    build: SideState,
    probe: SideState,
    lease: SpillLease,
}

impl PartitionedSpiller {
    /// Create a spiller for one join.
    ///
    /// `partitions` is clamped to 1 when the join is a cartesian product
    /// (`is_cross_product(spec.join_type)`) or keyless (either key list empty): hash-
    /// partitioning by key would break the cross product, so everything must
    /// share one partition.
    pub(super) fn new(
        spec: &GraceSpec,
        partitions: usize,
        per_partition_budget: usize,
        materialize_cap: usize,
        spill_dir: PathBuf,
        lease: SpillLease,
    ) -> Self {
        let build_keys: Vec<String> = spec.build_keys.iter().map(|s| s.to_string()).collect();
        let probe_keys: Vec<String> = spec.probe_keys.iter().map(|s| s.to_string()).collect();

        let partitions = if super::hash::is_cross_product(spec.join_type)
            || build_keys.is_empty()
            || probe_keys.is_empty()
            || partitions == 0
        {
            1
        } else {
            partitions
        };

        Self {
            partitions,
            per_partition_budget,
            materialize_cap,
            spill_dir,
            build_keys,
            probe_keys,
            join_type: spec.join_type.to_string(),
            limit: spec.limit,
            probe_collection: spec.probe_collection.to_string(),
            index_collection: spec.index_collection.to_string(),
            emit_unmatched_right: spec.emit_unmatched_right,
            null_aware: (spec.join_type == NULL_AWARE_ANTI).then(NullAwareFacts::default),
            build: SideState::new(partitions),
            probe: SideState::new(partitions),
            lease,
        }
    }

    /// Feed one build-side (RIGHT / index) row's raw msgpack value bytes.
    pub(super) fn push_build(&mut self, value: &[u8]) -> crate::Result<()> {
        if let Some(facts) = self.null_aware.as_mut()
            && !facts.record_build(value, &self.build_keys)?
        {
            return Ok(());
        }
        let p = (partition_hash(value, &self.build_keys)? % self.partitions as u64) as usize;
        push_row(
            &mut self.build,
            p,
            value,
            self.per_partition_budget,
            &self.spill_dir,
            "build",
            &mut self.lease,
        )
    }

    /// Feed one probe-side (LEFT) row's raw msgpack value bytes. Every build
    /// row must be pushed first: a null-aware anti join filters probe rows by
    /// the whole build side.
    pub(super) fn push_probe(&mut self, value: &[u8]) -> crate::Result<()> {
        if let Some(facts) = self.null_aware.as_mut()
            && !facts.admits_probe(value, &self.probe_keys)?
        {
            return Ok(());
        }
        let p = (partition_hash(value, &self.probe_keys)? % self.partitions as u64) as usize;
        push_row(
            &mut self.probe,
            p,
            value,
            self.per_partition_budget,
            &self.spill_dir,
            "probe",
            &mut self.lease,
        )
    }

    /// Consume the spiller: process every partition through a work queue that
    /// RE-PARTITIONS any partition whose build side exceeds `materialize_cap`
    /// (the full per-query budget — one partition is resident at a time here, so
    /// `per_partition_budget`, the push-time spill threshold, would wrongly flag
    /// well-distributed partitions) instead of materializing it whole. This bounds peak
    /// memory under join-key skew: the only thing held resident is one fitting
    /// (sub-)partition's build index + one streaming row, never a whole oversized
    /// partition. A genuinely unsplittable partition (identical-key skew) hits
    /// the [`MAX_DEPTH`] cap and returns [`crate::Error::MemoryExhausted`] —
    /// never an OOM, never a panic.
    ///
    /// The per-(sub-)partition probe runs with `usize::MAX` — NEVER the real
    /// `limit` (else up to P×limit rows). The GLOBAL `limit` is applied ONCE,
    /// after the queue drains, via `results.truncate(limit)`. Same rule as
    /// `grace_join_in_memory`.
    ///
    /// ## emit_unmatched_right across sub-partitions
    ///
    /// Per-(sub-)partition unmatched-right tracking stays correct WITHOUT cross-
    /// partition aggregation, recursively: a build row can only be matched by
    /// probe rows that hash to the SAME (sub-)partition under the SAME seed
    /// (`partition_hash_seeded` is deterministic, and the build and probe sides
    /// are always re-partitioned with the SAME seed + their respective keys). So
    /// if a build row is unmatched within its terminal sub-partition it is
    /// globally unmatched, and the existing per-partition
    /// `probe_hash_index(emit_unmatched_right=..)` emits exactly the right set.
    ///
    /// Each emitted row is charged to `output_budget` when one is given. Once
    /// it is past its limit no partition is probed further, and the caller
    /// fails the join.
    pub(super) fn finish_and_probe(
        self,
        output_budget: Option<&Cell<RowBudget>>,
        deadline: &DeadlineCheck,
    ) -> crate::Result<Vec<Vec<u8>>> {
        let budget_passed = || output_budget.is_some_and(|b| b.get().exceeded());
        // `x NOT IN (s)` with a NULL in a non-empty `s` is never true.
        if self
            .null_aware
            .as_ref()
            .is_some_and(|facts| facts.rejects_every_probe(&self.build_keys))
        {
            return Ok(Vec::new());
        }
        // Destructure self to move all fields out at once — no clones needed.
        let PartitionedSpiller {
            partitions,
            // `per_partition_budget` is the PUSH-TIME spill threshold; it is not
            // a materialization bound, so it is consumed only by `push_*` (which
            // already ran). The re-partition trigger below uses `materialize_cap`.
            per_partition_budget: _,
            materialize_cap,
            spill_dir,
            join_type,
            limit,
            probe_collection,
            index_collection,
            emit_unmatched_right,
            mut null_aware,
            build_keys,
            probe_keys,
            build,
            probe,
            mut lease,
        } = self;

        // Build &str views once (per call, not per-row).
        let build_key_refs: Vec<&str> = build_keys.iter().map(String::as_str).collect();
        let probe_key_refs: Vec<&str> = probe_keys.iter().map(String::as_str).collect();

        // Seed the work queue with the top-level partitions. A non-spilled
        // partition becomes an in-memory source (≤budget by construction); a
        // spilled partition is `finish()`ed to its on-disk path and becomes a
        // spilled source whose size will be checked below.
        let mut build_buffers = build.buffers;
        let mut build_spillers = build.spillers;
        let mut probe_buffers = probe.buffers;
        let mut probe_spillers = probe.spillers;

        let mut queue: Vec<WorkItem> = Vec::with_capacity(partitions);
        for i in 0..partitions {
            let build_src = side_source(
                build_spillers[i].take(),
                std::mem::take(&mut build_buffers[i]),
            )?;
            let probe_src = side_source(
                probe_spillers[i].take(),
                std::mem::take(&mut probe_buffers[i]),
            )?;
            queue.push(WorkItem {
                build: build_src,
                probe: probe_src,
                depth: 0,
            });
        }

        // `NOT IN` holds the probe rows a build row outside their partition
        // can reject: one pass over every partition's build rows decides each
        // before the partitions are probed and consumed.
        if let Some(facts) = null_aware.as_mut()
            && facts.holds_probes()
        {
            for item in &queue {
                for_each_source_row(&item.build, |row| facts.check_build_row(row, &build_keys))?;
            }
        }

        let mut results: Vec<Vec<u8>> = Vec::new();
        if let Some(facts) = null_aware {
            for row in facts.surviving_probes() {
                let merged = merge_join_docs_binary(&row, None, &probe_collection, "")?;
                if let Some(cell) = output_budget {
                    let mut budget = cell.get();
                    let fits = budget.charge(merged.len()).is_ok();
                    cell.set(budget);
                    if !fits {
                        return Ok(results);
                    }
                }
                results.push(merged);
            }
        }
        // `next_repartition_id` names the per-level sub-directory so re-partition
        // outputs from different oversized partitions never collide. All live
        // under `spill_dir`, so `drive_grace_build`'s recursive `remove_dir_all`
        // cleans them.
        let mut next_repartition_id: u64 = 0;

        while let Some(item) = queue.pop() {
            if deadline.expired_now() {
                return Err(crate::Error::DataPlane(ErrorCode::DeadlineExceeded));
            }
            if budget_passed() {
                break;
            }
            // Only a SPILLED build side is a re-partition candidate: its rows
            // stream back frame by frame rather than held whole. An IN-MEMORY
            // source is at or below its budget by construction, since a
            // partition spills the instant it crosses it.
            let is_spilled = matches!(item.build, PartitionSource::Spilled(_));
            let build_size = item.build.size_bytes()?;

            // Fits → materialize and probe directly. The bound is the FULL
            // per-query materialization budget (`materialize_cap`), NOT the
            // per-partition spill threshold: `finish_and_probe` holds ONE
            // partition resident at a time, so a partition is only too big to
            // materialize when it exceeds the whole-query budget. `materialize_cap
            // == 0` means "unlimited" (never re-partition), so everything fits.
            let fits = !is_spilled || materialize_cap == 0 || build_size <= materialize_cap;
            if fits {
                let build_docs = item.build.materialize()?;
                let probe_docs = item.probe.materialize()?;

                let index = HashIndex::build(&build_docs, &build_key_refs)?;
                // `join_filters: None` here: `probe_hash_index` evaluates no
                // residual predicate on this path, so the `?` never fires.
                let mut part = probe_hash_index(&ProbeParams {
                    probe_docs: &probe_docs,
                    index: &index,
                    index_docs: &build_docs,
                    probe_keys: &probe_key_refs,
                    join_type: &join_type,
                    limit: usize::MAX,
                    probe_collection: &probe_collection,
                    index_collection: &index_collection,
                    join_filters: None,
                    emit_unmatched_right,
                    output_budget,
                    deadline,
                })?;
                results.append(&mut part);
                continue;
            }

            // Oversized build side. If we cannot split further, the skew is
            // unsplittable (identical-key) — surface a deterministic error rather
            // than OOM by materializing it.
            if item.depth >= MAX_DEPTH {
                return Err(crate::Error::MemoryExhausted {
                    engine: "grace-join".into(),
                });
            }

            // RE-PARTITION: re-hash both sides with a FRESH seed into SUB_P sub-
            // partitions, streaming each spill file frame-by-frame (never whole-
            // file). The seed is derived from depth so build and probe use the
            // SAME seed (matching rows co-locate). Each level's outputs live in a
            // distinct sub-dir under `spill_dir`.
            let new_seed = new_seed_for(item.depth);
            let sub_dir = spill_dir.join(format!("rp-{next_repartition_id}-d{}", item.depth + 1));
            next_repartition_id += 1;

            let build_subs = repartition_side(
                item.build,
                &build_key_refs,
                new_seed,
                SUB_P,
                &sub_dir,
                "build",
                &mut lease,
            )?;
            let probe_subs = repartition_side(
                item.probe,
                &probe_key_refs,
                new_seed,
                SUB_P,
                &sub_dir,
                "probe",
                &mut lease,
            )?;

            // Enqueue SUB_P new items at depth+1. `repartition_side` always
            // returns exactly SUB_P sub-partition sources each, positionally
            // aligned by sub-partition index, so the zip pairs build/probe sub-
            // partitions that share a seed bucket. Each source is Spilled.
            for (bp, pp) in build_subs.into_iter().zip(probe_subs) {
                queue.push(WorkItem {
                    build: bp,
                    probe: pp,
                    depth: item.depth + 1,
                });
            }
        }

        results.truncate(limit);
        Ok(results)
    }
}

/// One unit of join work: a build + probe (sub-)partition pair sharing a hash
/// seed, plus the recursion depth that produced it.
struct WorkItem {
    build: PartitionSource,
    probe: PartitionSource,
    /// Re-partition depth: 0 for top-level partitions, +1 per re-partition.
    depth: u32,
}

/// Seed for re-partition `depth → depth+1`. A small deterministic sequence keyed
/// on depth: distinct from seed 0 (top-level) and distinct per level, so each
/// re-partition genuinely re-hashes distinct keys into new buckets.
fn new_seed_for(depth: u32) -> u64 {
    // `+1` so the first re-partition (depth 0 → 1) never reuses the top-level
    // seed 0. Odd multiplier spreads the per-depth seeds apart.
    (depth as u64 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15)
}

#[cfg(test)]
#[path = "grace_spill_tests.rs"]
mod tests;
