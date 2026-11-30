// SPDX-License-Identifier: BUSL-1.1

//! Bounded chunk emitter for `VectorResolvedDirectWrite` sub-records shared
//! by [`super::vector_primary`] and [`super::vector`].

use nodedb_physical::physical_plan::VectorResolvedMutation;
use nodedb_types::{PayloadIndexKind, VectorQuantization, VectorStorageDtype};
use nodedb_wal::record::RecordType;

use super::sink::{MsgpackArrayBudget, OpSink, msgpack_encoded_len};
use crate::control::server::wal_dispatch::{
    VectorResolvedDirectWritePayload, encode_vector_resolved_direct_write_payload,
};
use crate::wal::RedoSubRecord;

/// Target collection and index configuration shared across bounded
/// `VectorResolvedDirectWrite` chunks.
pub(super) struct VectorResolvedTarget<'a> {
    pub collection: &'a str,
    pub field: &'a str,
    pub quantization: VectorQuantization,
    pub storage_dtype: VectorStorageDtype,
    pub payload_indexes: &'a [(String, PayloadIndexKind)],
}

/// Bounded chunk emitter for `VectorResolvedDirectWrite` sub-records.
pub(super) struct VectorResolvedChunkWriter<'a> {
    target: VectorResolvedTarget<'a>,
    budget: Option<MsgpackArrayBudget>,
    mutations: Vec<VectorResolvedMutation>,
}

impl<'a> VectorResolvedChunkWriter<'a> {
    pub(super) fn new(
        target: VectorResolvedTarget<'a>,
        max_bytes: Option<usize>,
    ) -> crate::Result<Self> {
        let budget = match max_bytes {
            Some(limit) => {
                let empty = encode_chunk(&target, &[])?;
                Some(MsgpackArrayBudget::new(empty.len(), limit))
            }
            None => None,
        };
        Ok(Self {
            target,
            budget,
            mutations: Vec::new(),
        })
    }

    pub(super) fn push(
        &mut self,
        mutation: VectorResolvedMutation,
        ops: &mut dyn OpSink,
    ) -> crate::Result<()> {
        if self.budget.is_some() {
            let item_bytes = msgpack_encoded_len(
                &mutation,
                "vector resolved mutation",
                self.target.collection,
            )?;
            if let Some(budget) = self.budget.as_ref()
                && !self.mutations.is_empty()
                && !budget.fits_next(self.mutations.len(), item_bytes)
            {
                self.flush(ops)?;
            }
            if let Some(budget) = self.budget.as_mut() {
                budget.add(item_bytes);
            }
        }
        self.mutations.push(mutation);
        Ok(())
    }

    pub(super) fn flush(&mut self, ops: &mut dyn OpSink) -> crate::Result<()> {
        if self.mutations.is_empty() {
            return Ok(());
        }
        let mutations = std::mem::take(&mut self.mutations);
        ops.push(RedoSubRecord {
            record_type: RecordType::VectorResolvedDirectWrite as u32,
            payload: encode_chunk(&self.target, &mutations)?,
        });
        if let Some(budget) = self.budget.as_mut() {
            budget.reset();
        }
        Ok(())
    }
}

fn encode_chunk(
    target: &VectorResolvedTarget<'_>,
    mutations: &[VectorResolvedMutation],
) -> crate::Result<Vec<u8>> {
    encode_vector_resolved_direct_write_payload(VectorResolvedDirectWritePayload {
        collection: target.collection,
        field: target.field,
        quantization: target.quantization,
        storage_dtype: target.storage_dtype,
        payload_indexes: target.payload_indexes,
        mutations,
    })
}
