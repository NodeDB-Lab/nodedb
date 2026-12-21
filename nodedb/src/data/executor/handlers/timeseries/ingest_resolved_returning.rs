// SPDX-License-Identifier: BUSL-1.1

//! The `RETURNING` rows of a resolved timeseries ingest, decoded from the
//! landed rows' images.
//!
//! Each landed row's image is the row as a scan reads it. An image that
//! does not decode is corruption of the resolved record. The statement is
//! refused with the corruption error and one corruption report. It never
//! returns fewer rows than it stored.

/// The site name the corruption report carries.
const SITE: &str = "timeseries_resolved_returning";

/// Decode every landed row's image, in row order.
///
/// `Err(SegmentCorrupted)` for the first image that does not decode, after
/// filing its corruption report.
pub(super) fn decode_returning_images(
    collection: &str,
    images: &[&[u8]],
) -> crate::Result<Vec<rmpv::Value>> {
    images
        .iter()
        .enumerate()
        .map(|(row, image)| {
            crate::util::bounded_msgpack::read_value(image).map_err(|e| {
                let err = crate::Error::SegmentCorrupted {
                    detail: format!(
                        "timeseries '{collection}': the image of landed row {row} does not \
                         decode: {e}"
                    ),
                };
                crate::diag::timeseries_row_image_undecodable(&err, collection, SITE);
                err
            })
        })
        .collect()
}

#[cfg(test)]
#[path = "ingest_resolved_returning_tests.rs"]
mod tests;
