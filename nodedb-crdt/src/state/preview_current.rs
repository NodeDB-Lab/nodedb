// SPDX-License-Identifier: Apache-2.0

//! Non-mutating preview of a write that changes no row field.
//!
//! An interval-only sync delta moves a row's valid interval and carries no
//! Loro operation. Its post-image is the row as the authoritative state
//! holds it, so a write policy judges the row it leaves unchanged.

use loro::LoroValue;

use crate::error::{CrdtError, Result};
use crate::loro_value::loro_to_value;

use super::core::CrdtState;
use super::preview::{CrdtDeltaPreview, CrdtDeltaPreviewLimits};

impl CrdtState {
    /// Preview a write that leaves row `expected_row` of `expected_collection`
    /// as it is. Both images are the current row. The write set is empty and
    /// no operation is imported.
    ///
    /// An absent row previews with a `None` post-image. The caller decides
    /// whether a write with no row to change is refused.
    pub fn preview_current_row(
        &self,
        expected_collection: &str,
        expected_row: &str,
        limits: CrdtDeltaPreviewLimits,
    ) -> Result<CrdtDeltaPreview> {
        let pending_operations = self.doc.get_pending_txn_len();
        if pending_operations != 0 {
            return Err(CrdtError::PreviewSourceTransactionPending {
                operations: pending_operations,
            });
        }
        // Opening an absent root registers it, so the row is read only when
        // its collection already exists. The preview stays non-mutating.
        let collection_exists = match self.doc.get_value() {
            LoroValue::Map(roots) => roots.contains_key(expected_collection),
            _ => false,
        };
        let raw_image = if collection_exists {
            self.read_row(expected_collection, expected_row)
        } else {
            None
        };
        let image = raw_image.as_ref().map(loro_to_value).transpose()?;
        let image_msgpack = zerompk::to_msgpack_vec(&image)
            .map_err(|error| CrdtError::Loro(format!("preview current-row encode: {error}")))?;
        if image_msgpack.len() > limits.max_post_image_bytes {
            return Err(CrdtError::PreviewPostImageTooLarge {
                limit: limits.max_post_image_bytes,
                actual: image_msgpack.len(),
            });
        }
        Ok(CrdtDeltaPreview {
            write_set: Vec::new(),
            post_image: image,
            post_image_msgpack: image_msgpack.clone(),
            pre_image_msgpack: image_msgpack,
            resulting_frontier_digest: self.frontier_digest(),
            imported_ops: 0,
            trimmed_ops: 0,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn both_images_are_the_current_row() {
        let state = CrdtState::new(7).expect("state");
        state
            .upsert("docs", "d1", &[("title", LoroValue::String("a".into()))])
            .expect("write");
        let before = state.frontier_digest();
        let preview = state
            .preview_current_row("docs", "d1", CrdtDeltaPreviewLimits::default())
            .expect("preview");
        assert!(preview.post_image.is_some());
        assert_eq!(preview.post_image_msgpack, preview.pre_image_msgpack);
        assert!(preview.write_set.is_empty());
        assert_eq!(preview.imported_ops, 0);
        assert_eq!(preview.resulting_frontier_digest, before);
        assert_eq!(
            state.frontier_digest(),
            before,
            "the preview changes nothing"
        );
    }

    #[test]
    fn an_absent_row_previews_with_no_image() {
        let state = CrdtState::new(7).expect("state");
        let preview = state
            .preview_current_row("docs", "missing", CrdtDeltaPreviewLimits::default())
            .expect("preview");
        assert!(preview.post_image.is_none());
    }
}
