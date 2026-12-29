// SPDX-License-Identifier: BUSL-1.1

//! Document decoding helpers shared by the read paths.
//!
//! Every helper here takes the row's encoding as a REQUIRED parameter. Three
//! encodings share the sparse store — schemaless document bodies (standard
//! MessagePack), strict document bodies (Binary Tuples), and vector-primary
//! metadata sidecars (`zerompk` TAGGED `HashMap<String, Value>`) — and a
//! tagged map and a plain document map are both valid MessagePack maps that
//! begin with the same map header. No inspection of the stored bytes can
//! separate them, so a decoder that sniffs necessarily mis-reads one of them
//! and returns `[4,"alice"]` where the client asked for `alice`.

use crate::data::executor::scan_normalize::sparse_body_to_msgpack;
use crate::data::executor::sparse_body_format::SparseBodyFormatRef;
use crate::data::executor::{doc_format, strict_format};

/// Decode one sparse-store row to `serde_json::Value`, reusing a normalized
/// msgpack image the caller already built for it.
///
/// This is the single implementation of "which decoder does this encoding
/// need"; [`decode_scanned_document`] is the shorthand for callers that hold no
/// image. `normalized` is what
/// [`crate::data::executor::scan_normalize::sparse_body_to_msgpack`] returns for
/// `raw` — a caller that ran an RLS predicate has one in hand, and passing it
/// keeps a vector sidecar from being transcoded a second time here. `None`
/// means "not built", and then it is built only for the encodings whose decoder
/// actually reads it, so a strict row never pays for a msgpack image this
/// function would discard.
///
/// `format` is never derived from `raw`: see the module docs for why the bytes
/// cannot answer the question. The caller resolves it once from the
/// collection's registered kind via
/// [`crate::data::executor::core_loop::CoreLoop::sparse_body_format`].
///
/// The strict arm decodes from the Binary Tuple through `binary_tuple_to_json`
/// rather than from the normalized image, because that is the projection-facing
/// form — it drops the reserved bitemporal bookkeeping columns and applies the
/// strict value→JSON coercions. That is exactly why `raw` stays required
/// alongside `normalized`: the image is not a substitute for the stored bytes,
/// only an alternative source for the encodings that are msgpack-shaped.
///
/// A row that will not decode under its resolved encoding is an error, not a
/// `Null` document: a scan that renders it as `null` puts a row in the result
/// set that no client can tell apart from one whose columns really are null,
/// and the corruption never surfaces anywhere.
pub(in crate::data::executor) fn decode_scanned_row(
    raw: &[u8],
    normalized: Option<&[u8]>,
    format: SparseBodyFormatRef<'_>,
) -> crate::Result<serde_json::Value> {
    match format {
        SparseBodyFormatRef::Strict(schema) => {
            match strict_format::binary_tuple_to_json(raw, schema) {
                Some(doc) => Ok(doc),
                // A row written before the collection became strict is still a
                // schemaless MessagePack body; its own decode error is the one
                // worth reporting when that reading fails too.
                None => doc_format::render_document_json(raw),
            }
        }
        // The image is plain or native. A native image renders as its plain
        // form reads, so both storage forms of one row render alike.
        SparseBodyFormatRef::Document | SparseBodyFormatRef::VectorSidecar => match normalized {
            Some(image) => doc_format::render_document_json(image),
            None => doc_format::render_document_json(&sparse_body_to_msgpack(raw, format)?),
        },
    }
}

/// Decode one sparse-store row to `serde_json::Value` from its stored bytes
/// alone (window functions and the FTS hydration paths, which shape rows as
/// JSON).
///
/// Delegates to [`decode_scanned_row`] with no pre-built image. A caller that
/// has already normalized the row — to evaluate an RLS predicate against the
/// msgpack form, say — should call that directly and hand its image over
/// instead of coming through here, which would derive it a second time.
pub(in crate::data::executor) fn decode_scanned_document(
    value: &[u8],
    format: SparseBodyFormatRef<'_>,
) -> crate::Result<serde_json::Value> {
    decode_scanned_row(value, None, format)
}

/// The row [`decode_scanned_document`] decodes, each field in its stored
/// type.
pub(in crate::data::executor) fn decode_scanned_value(
    raw: &[u8],
    format: SparseBodyFormatRef<'_>,
) -> crate::Result<nodedb_types::Value> {
    match format {
        // A row written before the collection became strict is still a
        // schemaless body.
        SparseBodyFormatRef::Strict(schema) => {
            match strict_format::binary_tuple_to_row_value(raw, schema) {
                Some(row) => Ok(row),
                None => doc_format::decode_document_value(raw),
            }
        }
        SparseBodyFormatRef::Document => doc_format::decode_document_value(raw),
        SparseBodyFormatRef::VectorSidecar => {
            let fields = zerompk::from_msgpack::<
                std::collections::HashMap<String, nodedb_types::Value>,
            >(raw)
            .map_err(|error| crate::Error::Serialization {
                format: "msgpack".into(),
                detail: format!("vector sidecar cannot decode: {error}"),
            })?;
            Ok(nodedb_types::Value::Object(fields))
        }
    }
}

#[cfg(test)]
#[path = "decode_tests.rs"]
mod tests;
