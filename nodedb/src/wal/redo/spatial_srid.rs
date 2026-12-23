// SPDX-License-Identifier: BUSL-1.1

//! The fixed SRID of one spatial index a RESTORE installs: a
//! `RecordType::TimeseriesBatch` sub-record.
//!
//! An index keeps the first SRID its column held until the collection or
//! column is dropped, with or without a row left. A backup therefore carries
//! each index's SRID, and the RESTORE installs it ahead of the collection's
//! rows, at the same log position on every replica. The apply refuses the
//! batch when the destination index holds another SRID.
//!
//! The payload is the pair `("spatial_srid", SpatialSridRedo)`.

/// The discriminator a spatial-SRID payload opens with.
pub const SPATIAL_SRID: &str = "spatial_srid";

/// The SRID of one spatial index.
#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    serde::Serialize,
    serde::Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
#[msgpack(map)]
pub struct SpatialSridRedo {
    /// The collection, as the destination Data Plane stores it.
    pub collection: String,
    pub field: String,
    /// The SRID code.
    pub srid: u32,
}

impl SpatialSridRedo {
    /// Encode the sub-record payload.
    pub fn encode(&self) -> crate::Result<Vec<u8>> {
        zerompk::to_msgpack_vec(&(SPATIAL_SRID, self)).map_err(|e| crate::Error::Serialization {
            format: "msgpack".into(),
            detail: format!(
                "wal spatial SRID of '{}.{}': {e}",
                self.collection, self.field
            ),
        })
    }

    /// Decode a sub-record payload. `None` when it is no spatial SRID.
    pub fn decode(payload: &[u8]) -> Option<Self> {
        let (disc, redo) = zerompk::from_msgpack::<(String, Self)>(payload).ok()?;
        (disc == SPATIAL_SRID).then_some(redo)
    }
}

#[cfg(test)]
#[path = "spatial_srid_tests.rs"]
mod tests;
