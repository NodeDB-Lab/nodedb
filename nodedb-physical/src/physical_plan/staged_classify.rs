// SPDX-License-Identifier: Apache-2.0

//! Response payload of `MetaOp::ClassifyStagedWrite`: one page of a
//! Data-Plane grace-hash classify pass for `MERGE` or `UPDATE ... FROM`.

/// Classified update arm: `(doc_id, surrogate, new_body, old_body, ordinal)`.
pub type ClassifiedUpdateRow = (String, u32, Vec<u8>, Vec<u8>, u64);

/// One response page produced by `MetaOp::ClassifyStagedWrite`.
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
pub struct StagedClassifyPage {
    /// Zero-based page index returned by this response.
    pub part: u32,
    /// Whether this is the final page of the classify cursor.
    pub eof: bool,
    /// Rows staged directly into `txn_overlays` on part `0` when
    /// `stage_direct` is `true` (updates + deletes for `MERGE`, updates for
    /// `UPDATE ... FROM`).
    pub direct_affected: u64,
    /// Serialized `RowsPayload` chunks accumulated for directly staged rows on
    /// part `0` when `stage_direct` is `true` and `RETURNING` is present.
    pub direct_returning: Vec<Vec<u8>>,
    /// Classified update arms: `(doc_id, surrogate, new_body, old_body, ordinal)`.
    /// Populated when `stage_direct` is `false`.
    pub updates: Vec<ClassifiedUpdateRow>,
    /// Classified delete arms: `(doc_id, surrogate, pre_image_body, ordinal)`.
    /// Populated for `MERGE` deletes when `stage_direct` is `false`.
    pub deletes: Vec<(String, u32, Vec<u8>, u64)>,
    /// Classified insert arms: `(join_key, body, ordinal)`. Populated for
    /// `MERGE WHEN NOT MATCHED INSERT` on both `stage_direct = true` and `false`.
    pub inserts: Vec<(String, Vec<u8>, u64)>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn staged_classify_page_round_trips() {
        let page = StagedClassifyPage {
            part: 0,
            eof: false,
            direct_affected: 3,
            direct_returning: vec![vec![10, 20]],
            updates: vec![("k1".into(), 7, vec![1], vec![2], 4)],
            deletes: vec![("k2".into(), 8, vec![3], 5)],
            inserts: vec![("0".into(), vec![4], 6)],
        };
        let bytes = zerompk::to_msgpack_vec(&page).expect("encode");
        let decoded: StagedClassifyPage = zerompk::from_msgpack(&bytes).expect("decode");
        assert_eq!(decoded, page);
    }
}
