// SPDX-License-Identifier: BUSL-1.1

//! In-memory grace partitioner for the hash join.
//!
//! This is the building block that an upcoming integration step will wire into
//! `execute_hash_join` with spill + cap removal. It does NOT touch
//! `execute_hash_join` and adds NO spill — it is purely in-memory and produces
//! results IDENTICAL (as a multiset) to today's single-index hash join for
//! every join type.
//!
//! ## Why partitioning is correct
//!
//! The join matches rows when every key pair orders `Equal` under
//! `Value::sql_order` (see `hash_index.rs::HashIndex`). The partitioner hashes
//! each row's route key with a FIXED-SEED hasher. Two values that order
//! `Equal` share a route key, so two rows whose keys match always produce the
//! same `partition_hash` and land in the same partition. Any pair that
//! *could* match is never separated across partitions. Hash collisions between
//! non-matching rows are harmless: the per-partition `probe_hash_index` still
//! confirms each pair exactly as the un-partitioned path does.

use super::hash::{HashIndex, ProbeParams, probe_hash_index};
use super::scalar_left::JoinProbeFault;
use crate::data::executor::deadline::DeadlineCheck;

/// Immutable configuration for a grace-hash join — the join-key fields on each
/// side, the join type, the output limit, the collection/alias prefixes used to
/// qualify emitted columns, and whether unmatched build-side rows are emitted.
///
/// Bundled into one struct (like `ProbeParams`) so callers pass named fields
/// rather than a long, transposition-prone positional argument list.
pub(super) struct GraceSpec<'a> {
    pub(super) build_keys: &'a [&'a str],
    pub(super) probe_keys: &'a [&'a str],
    pub(super) join_type: &'a str,
    pub(super) limit: usize,
    pub(super) probe_collection: &'a str,
    pub(super) index_collection: &'a str,
    pub(super) emit_unmatched_right: bool,
}

/// Stable, fixed-seed partition hash over a document's join-key values.
///
/// Hashes the route key of the values [`HashIndex`] matches on, read
/// through the row's object format. A missing field reads as NULL. A plain
/// and a native row with equivalent key values co-locate. A row that is not
/// a decodable object is an error.
///
/// Only the key VALUES are hashed (never the field name), in `keys` order.
///
/// Uses [`std::hash::DefaultHasher`] (deterministic, fixed keys) rather than
/// `RandomState`: build and probe sides MUST hash identically across calls so
/// that equal-key rows co-locate in the same partition.
///
/// `keys` is generic over any `AsRef<str>` element type so callers can pass
/// `&[&str]` or `&[String]` without an intermediate `Vec<&str>` allocation.
///
/// This is the TOP-LEVEL partitioning hash and is defined as
/// `partition_hash_seeded(doc, keys, 0)` — the seed-`0` behavior is fixed and
/// must NOT change, since the spiller's top-level partition routing depends on
/// it being stable across calls.
pub(super) fn partition_hash<S: AsRef<str>>(
    doc: &[u8],
    keys: &[S],
) -> Result<u64, nodedb_query::EvalError> {
    // Delegate to the shared `nodedb-query` routing hash so the node-local grace
    // join and the cross-node shuffle producer compute byte-identical partitions
    // (build/probe co-location is a correctness invariant, not an optimization).
    nodedb_query::partition_hash(doc, keys)
}

/// Seeded variant of [`partition_hash`] used for RECURSIVE re-partitioning of a
/// skewed partition.
///
/// Re-partitioning a partition that overflowed its memory budget with the SAME
/// hash would deterministically reproduce the same split (every row lands in the
/// same sub-bucket), making no progress. Mixing a fresh `seed` into the hasher
/// BEFORE the route key redistributes DISTINCT keys across the sub-buckets
/// while preserving the co-location invariant WITHIN that seed: two rows with
/// equal keys still hash identically (same seed, same route key), so any pair that
/// could match still co-locates in the same sub-partition. (Identical-key skew
/// is therefore unsplittable at any seed — the depth cap in `grace_spill`
/// handles that case with a clean `MemoryExhausted`.)
///
/// The seed is written first so that the same `(seed, keys)` pair on the build
/// and probe sides produces matching routing.
pub(super) fn partition_hash_seeded<S: AsRef<str>>(
    doc: &[u8],
    keys: &[S],
    seed: u64,
) -> Result<u64, nodedb_query::EvalError> {
    nodedb_query::partition_hash_seeded(doc, keys, seed)
}

/// In-memory grace join: partition both inputs by `partition_hash`, then run
/// the reference `probe_hash_index` per partition and union the results.
///
/// Consumes OWNED Vecs and drains them into partition buffers BY MOVE (zero
/// clone in the hot path). In the integration step these owned Vecs come
/// straight from `execute_hash_join`.
///
/// `build_docs` is the RIGHT (index) side and `build_keys` its join-key fields;
/// `probe_docs` is the LEFT side and `probe_keys` its join-key fields,
/// positionally aligned with `build_keys`.
///
/// `limit` is the GLOBAL output limit. It is applied ONCE, after unioning all
/// partitions, via `results.truncate(limit)`. The per-partition probe is run
/// with `usize::MAX` so that no single partition prematurely truncates — using
/// the real limit per partition could emit up to `P × limit` rows.
///
/// ## Correctness notes
///
/// - Degenerate / cross joins are NOT partitioned. A cross join (or a keyless
///   join) is a cartesian product: every left row must still see every right
///   row, so hash-partitioning by key would break it. These run as a single
///   partition.
/// - Per-partition unmatched-right tracking is correct WITHOUT cross-partition
///   aggregation: a right row can only be matched by probe rows that hash to
///   its partition, so if it is unmatched within its partition it is globally
///   unmatched. `probe_hash_index` therefore emits exactly the right set of
///   unmatched-right rows per partition.
/// - `HashIndex`'s internal `doc_index` is relative to the slice passed to
///   `build`; we pass the same partition slice as `index_docs` to
///   `probe_hash_index`, so the indices align.
///
/// Reference (owned-Vec, fully in-memory) grace join, used as the
/// multiset-equivalence ORACLE by the streamed/spilling production path's tests.
///
/// The production grace path streams via `PartitionedSpiller`
/// (`grace_spill.rs`) / `drive_grace_build`; this version materializes both
/// sides and is intentionally simple so it can be trusted as the reference.
#[allow(dead_code)]
pub(super) fn grace_join_in_memory(
    build_docs: Vec<(String, Vec<u8>)>,
    probe_docs: Vec<(String, Vec<u8>)>,
    partitions: usize,
    spec: &GraceSpec,
) -> Result<Vec<Vec<u8>>, JoinProbeFault> {
    let build_keys = spec.build_keys;
    let probe_keys = spec.probe_keys;
    let join_type = spec.join_type;
    let limit = spec.limit;
    let probe_collection = spec.probe_collection;
    let index_collection = spec.index_collection;
    let emit_unmatched_right = spec.emit_unmatched_right;
    let no_deadline = DeadlineCheck::none();

    // Degenerate / cross → single partition. Partitioning a cross/keyless join
    // by hash would break the cartesian product (every left row must see every
    // right row), so run the whole thing through one `HashIndex` / probe.
    // `NOT IN` needs whole-build-side facts, so it runs as one partition.
    if super::hash::is_cross_product(join_type)
        || join_type == super::hash::NULL_AWARE_ANTI
        || build_keys.is_empty()
        || probe_keys.is_empty()
        || partitions <= 1
    {
        let index = HashIndex::build(&build_docs, build_keys)?;
        return probe_hash_index(&ProbeParams {
            probe_docs: &probe_docs,
            index: &index,
            index_docs: &build_docs,
            probe_keys,
            join_type,
            limit,
            probe_collection,
            index_collection,
            join_filters: None,
            emit_unmatched_right,
            output_budget: None,
            deadline: &no_deadline,
        });
    }

    // Drain both inputs into `partitions` buffers BY MOVE — no clone.
    let mut build_part: Vec<Vec<(String, Vec<u8>)>> = vec![vec![]; partitions];
    let mut probe_part: Vec<Vec<(String, Vec<u8>)>> = vec![vec![]; partitions];

    for row in build_docs {
        let idx = (partition_hash(&row.1, build_keys)? % partitions as u64) as usize;
        build_part[idx].push(row);
    }
    for row in probe_docs {
        let idx = (partition_hash(&row.1, probe_keys)? % partitions as u64) as usize;
        probe_part[idx].push(row);
    }

    // Probe each partition independently. Use `usize::MAX` as the per-partition
    // limit — NEVER the real limit (else up to P×limit rows). Truncate once,
    // globally, after unioning.
    let mut results: Vec<Vec<u8>> = Vec::new();
    for i in 0..partitions {
        let index = HashIndex::build(&build_part[i], build_keys)?;
        let mut part_results = probe_hash_index(&ProbeParams {
            probe_docs: &probe_part[i],
            index: &index,
            index_docs: &build_part[i],
            probe_keys,
            join_type,
            limit: usize::MAX,
            probe_collection,
            index_collection,
            join_filters: None,
            emit_unmatched_right,
            output_budget: None,
            deadline: &no_deadline,
        })?;
        results.append(&mut part_results);
    }

    results.truncate(limit);
    Ok(results)
}

#[cfg(test)]
#[path = "grace_partitioner_tests.rs"]
mod tests;
