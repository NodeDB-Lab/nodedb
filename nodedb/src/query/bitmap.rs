// SPDX-License-Identifier: BUSL-1.1

use roaring::RoaringBitmap;

/// Build a roaring bitmap from a set of document IDs.
///
/// Used for pre-filtering during HNSW vector search: the bitmap indicates
/// which document IDs satisfy metadata predicates, so the vector engine
/// can skip non-matching candidates during traversal.
pub fn from_ids(ids: impl IntoIterator<Item = u32>) -> RoaringBitmap {
    ids.into_iter().collect()
}

/// Intersect two bitmaps (AND). Used to combine multiple filter predicates.
pub fn intersect(a: &RoaringBitmap, b: &RoaringBitmap) -> RoaringBitmap {
    a & b
}

/// Union two bitmaps (OR). Used for OR-combined predicates.
pub fn union(a: &RoaringBitmap, b: &RoaringBitmap) -> RoaringBitmap {
    a | b
}

/// Serialize a bitmap to bytes for cross-plane transport via SPSC.
pub fn serialize(bitmap: &RoaringBitmap) -> crate::Result<Vec<u8>> {
    let mut buf = Vec::with_capacity(bitmap.serialized_size());
    bitmap
        .serialize_into(&mut buf)
        .map_err(|e| crate::Error::Serialization {
            format: "roaring_bitmap".into(),
            detail: format!("serialize: {e}"),
        })?;
    Ok(buf)
}

/// Deserialize a bitmap from bytes received via SPSC.
pub fn deserialize(bytes: &[u8]) -> crate::Result<RoaringBitmap> {
    RoaringBitmap::deserialize_from(bytes).map_err(|e| crate::Error::Serialization {
        format: "roaring_bitmap".into(),
        detail: format!("deserialize: {e}"),
    })
}

#[cfg(test)]
#[path = "bitmap_tests.rs"]
mod tests;
