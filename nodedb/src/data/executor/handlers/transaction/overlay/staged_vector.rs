// SPDX-License-Identifier: BUSL-1.1

//! The staged body of one vector-primary row.
//!
//! A vector-primary row is one surrogate-keyed row whose vector lives in
//! HNSW and whose payload lives in the sparse-store sidecar. Staging keeps
//! both in a single [`Staged::Put`](super::Staged::Put) body so an
//! in-transaction search can rank the vector and an in-transaction point
//! read or scan can render the sidecar. The sidecar bytes are the exact
//! bytes `write_vector_direct_row` stores at COMMIT, so a read of the
//! staged row and a read after COMMIT decode through the same converter.

/// The staged body of a vector-primary `Staged::Put`.
#[derive(Debug, Clone, PartialEq, zerompk::ToMessagePack, zerompk::FromMessagePack)]
pub struct StagedVectorRow {
    /// FP32 vector the row's HNSW node carries at COMMIT.
    pub vector: Vec<f32>,
    /// `zerompk` TAGGED payload sidecar, as the sparse store holds it.
    pub sidecar: Vec<u8>,
}

impl StagedVectorRow {
    /// Encode for the overlay.
    pub fn to_bytes(&self) -> crate::Result<Vec<u8>> {
        zerompk::to_msgpack_vec(self).map_err(|e| crate::Error::Serialization {
            format: "msgpack".into(),
            detail: format!("staged vector-primary row encode: {e}"),
        })
    }

    /// Decode a staged body. A body that does not decode is a broken
    /// overlay invariant, never an absent row.
    pub fn from_bytes(bytes: &[u8]) -> crate::Result<Self> {
        zerompk::from_msgpack(bytes).map_err(|e| crate::Error::Serialization {
            format: "msgpack".into(),
            detail: format!("staged vector-primary row decode: {e}"),
        })
    }
}

#[cfg(test)]
#[path = "staged_vector_tests.rs"]
mod tests;
