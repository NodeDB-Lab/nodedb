// SPDX-License-Identifier: BUSL-1.1

//! The decoded rows of a `columnar_image` record, and how an install removes
//! the base rows they displace.

use nodedb_types::columnar::{ColumnarImageWalRecord, ColumnarSchema};
use nodedb_types::{Surrogate, Value};

use crate::bridge::envelope::ErrorCode;
use crate::data::executor::handlers::columnar_write::ndb_field_to_value;

/// One decoded row of a `columnar_image` record.
pub(super) struct ImageRow {
    pub(super) surrogate: Surrogate,
    pub(super) prior_pk: Option<Value>,
    pub(super) image: Option<Value>,
    /// The stamp the transaction's resolve fixed for the row's version.
    pub(super) system_from: Option<i64>,
}

/// How an install removes the base rows its record displaces.
pub(super) enum Removals {
    /// End each base row at the transaction's stamp: a collection that is
    /// not bitemporal. The ended row stays as history.
    Erase {
        pks: Vec<Value>,
        system_from: Option<i64>,
    },
    /// Close each base key with a tombstone at its stamp: a bitemporal
    /// collection.
    Close(Vec<(Value, i64)>),
}

impl Removals {
    pub(super) fn len(&self) -> usize {
        match self {
            Self::Erase { pks, .. } => pks.len(),
            Self::Close(closes) => closes.len(),
        }
    }
}

/// Decode every row, or name the first one that does not decode.
pub(super) fn decode_rows(record: &ColumnarImageWalRecord) -> crate::Result<Vec<ImageRow>> {
    let decode = |bytes: &[u8], what: &str, surrogate: u32| -> crate::Result<Option<Value>> {
        if bytes.is_empty() {
            return Ok(None);
        }
        nodedb_types::value_from_msgpack(bytes)
            .map(Some)
            .map_err(|e| crate::Error::Serialization {
                format: "msgpack".into(),
                detail: format!("{what} of surrogate {surrogate} does not decode: {e}"),
            })
    };
    record
        .rows
        .iter()
        .map(|row| {
            let image = decode(&row.image_msgpack, "image", row.surrogate)?;
            if let Some(image) = &image
                && !matches!(image, Value::Object(_))
            {
                return Err(crate::Error::Internal {
                    detail: format!("image of surrogate {} is not an object", row.surrogate),
                });
            }
            Ok(ImageRow {
                surrogate: Surrogate::new(row.surrogate),
                prior_pk: decode(&row.prior_pk_msgpack, "base key", row.surrogate)?,
                image,
                system_from: row.system_from,
            })
        })
        .collect()
}

/// The schema-ordered values of `image`, with bitemporal columns taken from
/// the image as written.
pub(super) fn image_values(
    schema: &ColumnarSchema,
    image: &Value,
) -> Result<Vec<Value>, ErrorCode> {
    let Value::Object(fields) = image else {
        return Err(ErrorCode::Internal {
            detail: "columnar image is not an object".into(),
        });
    };
    schema
        .columns
        .iter()
        .map(|col| ndb_field_to_value(fields.get(&col.name), col))
        .collect::<crate::Result<Vec<Value>>>()
        .map_err(ErrorCode::from)
}
