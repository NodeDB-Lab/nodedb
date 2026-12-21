// SPDX-License-Identifier: BUSL-1.1

//! The result of one fan-out/gather cycle, before any merge.
//!
//! A gather keeps each answering core's or shard's payload as that core
//! produced it. Each consumer builds the shape it reads on demand:
//!
//! - [`GatherOutcome::merged_array`]: one msgpack array of every element,
//!   for a consumer whose producers answer only row arrays. Every payload
//!   must be a msgpack array.
//! - [`GatherOutcome::merged_rows`]: one msgpack array of every relational
//!   row. A payload is a row array, or one point-read row as a bare map.
//! - [`GatherOutcome::payloads`]: the per-core payloads, for a consumer that
//!   reads one structured envelope per core (an array slice).
//! - [`GatherOutcome::single_core_shape`]: the payload a single core
//!   produces, for a node-level result.
//!
//! A gather parses no payload. A consumer that reads no rows, such as a
//! purge barrier, parses none.

use crate::control::server::payload_merge::{
    encode_msgpack_array, merge_msgpack_arrays, merge_payload_rows,
};
use crate::types::{Lsn, ReadShards, VShardId};

use super::gather::finalize_aggregate;

/// Outcomes of a full fan-out/gather cycle across all Data-Plane cores.
pub struct GatherOutcome {
    /// Every non-empty payload, one per answering core or shard, in answer
    /// order, each in the shape its producer wrote.
    pub(super) payloads: Vec<Vec<u8>>,
    /// Maximum watermark LSN seen across all responding cores. Retained as the
    /// scalar fence value for Strong-consistency callers that need one LSN.
    pub watermark_lsn: Lsn,
    /// The vShards every responding core read. The transaction read-set
    /// homes an entry on each. Distinct from `watermark_lsn`.
    pub read_vshards: ReadShards,
    /// Per-shard watermark LSNs — one `(vshard, watermark_lsn)` per responding
    /// core, NOT collapsed to the max. The transaction read-set records one
    /// entry per participating shard from this, so a predicate read fanned over
    /// N cores is validated against each core's own version rather than a
    /// single global max.
    pub shard_watermarks: Vec<(VShardId, Lsn)>,
}

impl GatherOutcome {
    /// An outcome of `payloads` that carries no watermark and no read
    /// vShard. Empty payloads are dropped.
    pub(super) fn without_reads(payloads: Vec<Vec<u8>>) -> Self {
        Self {
            payloads: payloads.into_iter().filter(|p| !p.is_empty()).collect(),
            watermark_lsn: Lsn::ZERO,
            read_vshards: ReadShards::new(),
            shard_watermarks: Vec::new(),
        }
    }

    /// Every non-empty payload, one per answering core or shard.
    pub fn payloads(&self) -> &[Vec<u8>] {
        &self.payloads
    }

    /// One msgpack array of every element of every payload, in answer order.
    ///
    /// Every payload must be one msgpack array. Any other payload is a
    /// `Codec` error, never an element.
    pub fn merged_array(&self) -> crate::Result<Vec<u8>> {
        merge_msgpack_arrays(&self.payloads)
    }

    /// One msgpack array of every relational row of every payload, in answer
    /// order, passed through [`finalize_aggregate`] when the gather is a
    /// `Gather{as_aggregate: true}`.
    ///
    /// A payload is a row array, or a point read's one row as a bare map
    /// (see `payload_merge::payload_rows`). Any other payload is a `Codec`
    /// error.
    pub fn merged_rows(&self, as_aggregate: bool) -> crate::Result<Vec<u8>> {
        let merged = merge_payload_rows(&self.payloads)?;
        Ok(if as_aggregate {
            finalize_aggregate(&merged)
        } else {
            merged
        })
    }

    /// The payload in the shape a single core produces.
    ///
    /// No payload is an empty msgpack array. One payload returns verbatim,
    /// whatever its shape. Two or more merge as row arrays through
    /// [`Self::merged_array`].
    pub fn single_core_shape(&self) -> crate::Result<Vec<u8>> {
        match self.payloads.as_slice() {
            [] => Ok(encode_msgpack_array(&[])),
            [one] => Ok(one.clone()),
            _ => self.merged_array(),
        }
    }
}

#[cfg(test)]
#[path = "gather_outcome_tests.rs"]
mod tests;
