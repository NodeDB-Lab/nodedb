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

use crate::data::executor::sparse_body_format::SparseBodyFormatRef;
use crate::data::executor::{doc_format, strict_format};

/// Decode one sparse-store row, each field in its stored type.
///
/// `format` is never derived from `raw`: see the module docs for why the bytes
/// cannot answer the question. The caller resolves it once from the
/// collection's registered kind via
/// [`crate::data::executor::core_loop::CoreLoop::sparse_body_format`].
///
/// The strict arm drops the reserved bitemporal bookkeeping columns, which the
/// normalized msgpack image keeps.
///
/// A row that will not decode under its resolved encoding is an error, not a
/// `Null` document: a scan that renders it as `null` puts a row in the result
/// set that no client can tell apart from one whose columns really are null.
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
