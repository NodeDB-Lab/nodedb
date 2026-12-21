// SPDX-License-Identifier: Apache-2.0

//! Streaming `SegmentWriter` — appends tile payloads, finalises with footer.
//!
//! Layout: `[ HEADER | framed_tile_0 | framed_tile_1 | ... | footer_block | trailer ]`.
//! Each tile is encoded as zerompk + framed (length + CRC). Tile
//! offsets and MBRs are recorded in-memory and flushed in the footer.

use super::format::{
    SegmentFooter, SegmentHeader, TileEntry, TileKind, framing::BlockFraming, header::HEADER_SIZE,
};
use crate::error::{ArrayError, ArrayResult};
use crate::tile::dense_tile::DenseTile;
use crate::tile::sparse_tile::SparseTile;
use crate::types::TileId;

pub struct SegmentWriter {
    schema_hash: u64,
    buf: Vec<u8>,
    entries: Vec<TileEntry>,
    finished: bool,
}

impl SegmentWriter {
    pub fn new(schema_hash: u64) -> Self {
        let mut buf = Vec::new();
        SegmentHeader::new(schema_hash).encode_to(&mut buf);
        Self {
            schema_hash,
            buf,
            entries: Vec::new(),
            finished: false,
        }
    }

    /// Append a sparse tile version stored under `placement` (see
    /// [`TileEntry::placement`]).
    pub fn append_sparse(
        &mut self,
        tile_id: TileId,
        placement: u32,
        tile: &SparseTile,
    ) -> ArrayResult<()> {
        let mut payload = Vec::new();
        crate::codec::tile_encode::encode_sparse_tile(tile, &mut payload)?;
        self.append_framed(
            tile_id,
            placement,
            TileKind::Sparse,
            &payload,
            tile.mbr.clone(),
        )
    }

    /// Append a dense tile version stored under `placement` (see
    /// [`TileEntry::placement`]).
    pub fn append_dense(
        &mut self,
        tile_id: TileId,
        placement: u32,
        tile: &DenseTile,
    ) -> ArrayResult<()> {
        let payload = zerompk::to_msgpack_vec(tile).map_err(|e| ArrayError::SegmentCorruption {
            detail: format!("dense tile encode failed: {e}"),
        })?;
        self.append_framed(
            tile_id,
            placement,
            TileKind::Dense,
            &payload,
            tile.mbr.clone(),
        )
    }

    fn append_framed(
        &mut self,
        tile_id: TileId,
        placement: u32,
        kind: TileKind,
        payload: &[u8],
        mbr: crate::tile::mbr::TileMBR,
    ) -> ArrayResult<()> {
        if let Some(last) = self.entries.last()
            && tile_id <= last.tile_id
        {
            return Err(ArrayError::SegmentCorruption {
                detail: format!(
                    "tile IDs not strictly monotonic ascending: \
                     prev=({},{}) new=({},{})",
                    last.tile_id.hilbert_prefix,
                    last.tile_id.system_from_ms,
                    tile_id.hilbert_prefix,
                    tile_id.system_from_ms,
                ),
            });
        }
        let framed_len = checked_framed_len(payload.len())?;
        let offset = self.buf.len() as u64;
        let written = BlockFraming::encode(payload, &mut self.buf);
        debug_assert_eq!(written, framed_len as usize);
        self.entries.push(TileEntry::new(
            tile_id, placement, kind, offset, framed_len, mbr,
        ));
        Ok(())
    }

    pub fn tile_count(&self) -> usize {
        self.entries.len()
    }

    /// Finalise the segment by appending the footer + trailer. Consumes
    /// the writer and returns the complete byte vector.
    ///
    /// When `kek` is `Some`, the assembled plaintext buffer is wrapped in an
    /// AES-256-GCM `SEGA` envelope before being returned. When `None`, the
    /// raw `NDAS` segment bytes are returned.
    pub fn finish(
        mut self,
        kek: Option<&nodedb_wal::crypto::WalEncryptionKey>,
    ) -> ArrayResult<Vec<u8>> {
        if self.finished {
            return Err(ArrayError::SegmentCorruption {
                detail: "SegmentWriter::finish called twice".into(),
            });
        }
        let footer = SegmentFooter::new(self.schema_hash, std::mem::take(&mut self.entries));
        footer.encode_to(&mut self.buf)?;
        self.finished = true;

        if let Some(key) = kek {
            return super::encrypt::encrypt_segment(key, &self.buf);
        }

        Ok(self.buf)
    }

    pub fn header_size(&self) -> usize {
        HEADER_SIZE
    }
}

fn checked_framed_len(payload_len: usize) -> ArrayResult<u32> {
    payload_len
        .checked_add(super::format::framing::FRAMING_OVERHEAD)
        .and_then(|n| u32::try_from(n).ok())
        .ok_or_else(|| ArrayError::SegmentCorruption {
            detail: format!("framed tile length exceeds u32::MAX: payload_len={payload_len}"),
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::ArraySchemaBuilder;
    use crate::schema::attr_spec::{AttrSpec, AttrType};
    use crate::schema::dim_spec::{DimSpec, DimType};
    use crate::tile::sparse_tile::{SparseRow, SparseTileBuilder};
    use crate::types::cell_value::value::CellValue;
    use crate::types::coord::value::CoordValue;
    use crate::types::domain::{Domain, DomainBound};

    /// Finish a writer without encryption — convenience for existing tests.
    fn finish_plain(w: SegmentWriter) -> crate::error::ArrayResult<Vec<u8>> {
        w.finish(None)
    }

    fn schema() -> crate::schema::ArraySchema {
        ArraySchemaBuilder::new("g")
            .dim(DimSpec::new(
                "x",
                DimType::Int64,
                Domain::new(DomainBound::Int64(0), DomainBound::Int64(15)),
            ))
            .dim(DimSpec::new(
                "y",
                DimType::Int64,
                Domain::new(DomainBound::Int64(0), DomainBound::Int64(15)),
            ))
            .attr(AttrSpec::new("v", AttrType::Int64, true))
            .tile_extents(vec![4, 4])
            .build()
            .unwrap()
    }

    fn sparse_tile(s: &crate::schema::ArraySchema) -> SparseTile {
        let mut b = SparseTileBuilder::new(s);
        b.push_row(SparseRow::live(
            &[CoordValue::Int64(1), CoordValue::Int64(2)],
            &[CellValue::Int64(10)],
            nodedb_types::Surrogate::new(1),
            0,
            nodedb_types::OPEN_UPPER,
        ))
        .unwrap();
        b.push_row(SparseRow::live(
            &[CoordValue::Int64(3), CoordValue::Int64(0)],
            &[CellValue::Int64(20)],
            nodedb_types::Surrogate::new(2),
            0,
            nodedb_types::OPEN_UPPER,
        ))
        .unwrap();
        b.build()
    }

    #[test]
    fn writer_round_trip_via_footer() {
        let s = schema();
        let mut w = SegmentWriter::new(0x1234);
        w.append_sparse(TileId::snapshot(1), 0, &sparse_tile(&s))
            .unwrap();
        w.append_sparse(TileId::snapshot(2), 9, &sparse_tile(&s))
            .unwrap();
        let bytes = finish_plain(w).unwrap();
        let footer = SegmentFooter::decode(&bytes).unwrap();
        assert_eq!(footer.schema_hash, 0x1234);
        assert_eq!(footer.tiles.len(), 2);
        assert_eq!(footer.tiles[0].tile_id.hilbert_prefix, 1);
        assert_eq!(footer.tiles[1].tile_id.hilbert_prefix, 2);
        // Each tile version keeps the placement it was stored under.
        assert_eq!(footer.tiles[0].placement, 0);
        assert_eq!(footer.tiles[1].placement, 9);
    }

    #[test]
    fn writer_emits_header_first() {
        let w = SegmentWriter::new(0xAA);
        let bytes = finish_plain(w).unwrap();
        let h = SegmentHeader::decode(&bytes).unwrap();
        assert_eq!(h.schema_hash, 0xAA);
    }

    #[test]
    fn writer_rejects_non_monotonic_tile_ids() {
        let s = schema();
        let mut w = SegmentWriter::new(0x1234);
        w.append_sparse(TileId::new(2, 100), 0, &sparse_tile(&s))
            .unwrap();
        let err = w
            .append_sparse(TileId::new(1, 100), 0, &sparse_tile(&s))
            .unwrap_err();
        assert!(
            matches!(err, crate::error::ArrayError::SegmentCorruption { .. }),
            "expected SegmentCorruption, got {err:?}"
        );
    }

    #[test]
    fn writer_allows_same_prefix_different_system_times() {
        let s = schema();
        let mut w = SegmentWriter::new(0x1234);
        w.append_sparse(TileId::new(5, 100), 0, &sparse_tile(&s))
            .unwrap();
        w.append_sparse(TileId::new(5, 200), 0, &sparse_tile(&s))
            .unwrap();
        let bytes = finish_plain(w).unwrap();
        let footer = SegmentFooter::decode(&bytes).unwrap();
        assert_eq!(footer.tiles.len(), 2);
        assert_eq!(footer.tiles[0].tile_id, TileId::new(5, 100));
        assert_eq!(footer.tiles[1].tile_id, TileId::new(5, 200));
    }

    fn test_kek() -> nodedb_wal::crypto::WalEncryptionKey {
        nodedb_wal::crypto::WalEncryptionKey::from_bytes(&[0x42u8; 32]).unwrap()
    }

    #[test]
    fn array_segment_encrypted_at_rest() {
        let s = schema();
        let mut w = SegmentWriter::new(0xCAFE);
        w.append_sparse(TileId::snapshot(1), 0, &sparse_tile(&s))
            .unwrap();
        let kek = test_kek();
        let bytes = w.finish(Some(&kek)).unwrap();
        // Output must start with SEGA, not NDAS.
        assert_eq!(&bytes[..4], b"SEGA");
        // Must not start with plaintext NDAS magic.
        assert_ne!(&bytes[..4], b"NDAS");
    }

    #[test]
    fn array_segment_refuses_plaintext_with_kek() {
        // Write an encrypted segment, then verify the reader rejects it
        // when presented without a KEK.
        let s = schema();
        let mut w = SegmentWriter::new(0xBEEF);
        w.append_sparse(TileId::snapshot(1), 0, &sparse_tile(&s))
            .unwrap();
        let kek = test_kek();
        let encrypted = w.finish(Some(&kek)).unwrap();
        // Attempt to open without KEK — must return MissingKek.
        let err = super::super::reader::SegmentReader::open_with_kek(&encrypted, None).unwrap_err();
        assert!(
            matches!(err, crate::error::ArrayError::MissingKek),
            "expected MissingKek, got {err:?}"
        );
    }

    #[test]
    fn array_segment_refuses_encrypted_without_kek() {
        // Write a plaintext segment, then verify the reader rejects it
        // when presented with a KEK (encryption enforcement).
        let s = schema();
        let mut w = SegmentWriter::new(0xDEAD);
        w.append_sparse(TileId::snapshot(1), 0, &sparse_tile(&s))
            .unwrap();
        let plaintext = w.finish(None).unwrap();
        let kek = test_kek();
        // Attempt to open plaintext with KEK — must return KekRequired.
        let err =
            super::super::reader::SegmentReader::open_with_kek(&plaintext, Some(&kek)).unwrap_err();
        assert!(
            matches!(err, crate::error::ArrayError::KekRequired),
            "expected KekRequired, got {err:?}"
        );
    }

    #[test]
    fn array_segment_handle_decrypts_into_owned_buffer() {
        // Encrypt a multi-tile segment and round-trip it through the full
        // SegmentReader::open_with_kek path.
        let s = schema();
        let mut w = SegmentWriter::new(0x1234);
        w.append_sparse(TileId::new(1, 100), 0, &sparse_tile(&s))
            .unwrap();
        w.append_sparse(TileId::new(2, 200), 0, &sparse_tile(&s))
            .unwrap();
        let kek = test_kek();
        let encrypted = w.finish(Some(&kek)).unwrap();
        let owned = super::super::reader::OwnedSegmentReader::open_with_kek(&encrypted, Some(&kek))
            .unwrap();
        let reader = owned.reader();
        assert_eq!(reader.tile_count(), 2);
    }

    #[test]
    fn array_segment_encrypted_roundtrip_multiple_tiles() {
        let s = schema();
        let mut w = SegmentWriter::new(0xABCD);
        for i in 1u64..=5 {
            w.append_sparse(TileId::new(i, i as i64 * 100), 0, &sparse_tile(&s))
                .unwrap();
        }
        let kek = test_kek();
        let encrypted = w.finish(Some(&kek)).unwrap();
        let owned = super::super::reader::OwnedSegmentReader::open_with_kek(&encrypted, Some(&kek))
            .unwrap();
        let reader = owned.reader();
        assert_eq!(reader.tile_count(), 5);
        for idx in 0..5 {
            let tile = reader.read_tile(idx).unwrap();
            assert!(matches!(tile, super::super::reader::TilePayload::Sparse(_)));
        }
    }

    #[test]
    fn checked_framed_len_rejects_overflow_above_u32_max() {
        use super::super::format::framing::FRAMING_OVERHEAD;
        let max_payload = (u32::MAX as usize) - FRAMING_OVERHEAD;
        assert_eq!(checked_framed_len(max_payload).unwrap(), u32::MAX);
        assert!(matches!(
            checked_framed_len(max_payload + 1),
            Err(ArrayError::SegmentCorruption { .. })
        ));
        assert!(matches!(
            checked_framed_len(usize::MAX),
            Err(ArrayError::SegmentCorruption { .. })
        ));
    }
}
