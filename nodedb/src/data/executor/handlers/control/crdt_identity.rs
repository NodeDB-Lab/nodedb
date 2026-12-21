// SPDX-License-Identifier: BUSL-1.1

//! The document id a materialized CRDT row carries in its stored body.
//!
//! A CRDT row is addressed by its Loro row id, the document id. A client
//! that keys a document by that id, as Lite's `document_put` does, does not
//! repeat it among the row's fields. The sparse store keys the row by its
//! surrogate, and a schemaless row with no identity field reads its identity
//! from that surrogate. The stored body therefore names the document id
//! under the collection's identity column, as a native keyed write's body
//! does. SQL reads, shape snapshots and change events then name the row by
//! the id the client wrote.
//!
//! A strict collection reads its identity from its schema's key column and
//! takes the body as the row encodes it, so its body is left unchanged.

use std::borrow::Cow;

use nodedb_physical::physical_plan::StorageMode;
use nodedb_query::msgpack_scan;
use nodedb_types::Value;

use crate::data::executor::core_loop::CoreLoop;
use crate::types::{DatabaseId, TenantId};

impl CoreLoop {
    /// The column a materialized CRDT row of `collection` names its
    /// document id under: the identity column of a schemaless collection.
    /// `None` for a strict collection. An unregistered collection is
    /// schemaless.
    pub(super) fn crdt_identity_column(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
    ) -> Option<String> {
        let strict = self
            .judged_doc_config_of(DatabaseId::new(database_id), TenantId::new(tid), collection)
            .is_some_and(|config| matches!(config.storage_mode, StorageMode::Strict { .. }));
        (!strict).then(|| self.identity_column(database_id, tid, collection))
    }
}

/// `body` as the sparse store keeps the CRDT row of `document_id`: with
/// `document_id` under `column` when the body names no `column`.
///
/// `body` is the native object `[7, {field: tagged value}]` a CRDT row
/// encodes to, or a plain MessagePack map. Any other body is returned
/// unchanged, and the put path judges it.
///
/// A body that names another identity keeps it; the sync contract for
/// that case is not decided here.
pub(super) fn carry_document_id<'a>(
    body: &'a [u8],
    document_id: &str,
    column: &str,
) -> crate::Result<Cow<'a, [u8]>> {
    if crate::data::executor::response_codec::is_native_row(body) {
        let Value::Object(mut fields) =
            nodedb_types::object_msgpack::decode_object(body).map_err(|e| {
                crate::Error::Internal {
                    detail: format!("crdt row '{document_id}': body does not decode: {e}"),
                }
            })?
        else {
            return Err(crate::Error::Internal {
                detail: format!("crdt row '{document_id}': body is not an object"),
            });
        };
        if fields.contains_key(column) {
            return Ok(Cow::Borrowed(body));
        }
        fields.insert(column.to_string(), Value::String(document_id.to_string()));
        return zerompk::to_msgpack_vec(&Value::Object(fields))
            .map(Cow::Owned)
            .map_err(|e| crate::Error::Serialization {
                format: "msgpack".into(),
                detail: format!("crdt row '{document_id}': body encode failed: {e}"),
            });
    }
    if msgpack_scan::map_header(body, 0).is_none()
        || msgpack_scan::extract_field(body, 0, column).is_some()
    {
        return Ok(Cow::Borrowed(body));
    }
    Ok(Cow::Owned(msgpack_scan::inject_str_field(
        body,
        column,
        document_id,
    )))
}

#[cfg(test)]
#[path = "crdt_identity_tests.rs"]
mod tests;
