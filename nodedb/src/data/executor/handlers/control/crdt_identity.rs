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
mod tests {
    use std::collections::HashMap;

    use super::*;

    fn native(fields: &[(&str, Value)]) -> Vec<u8> {
        let map: HashMap<String, Value> = fields
            .iter()
            .map(|(k, v)| ((*k).to_string(), v.clone()))
            .collect();
        zerompk::to_msgpack_vec(&Value::Object(map)).expect("encode native body")
    }

    fn read(body: &[u8]) -> HashMap<String, Value> {
        match nodedb_types::object_msgpack::decode_object(body).expect("decode stored body") {
            Value::Object(fields) => fields,
            other => panic!("stored body must be an object, got {other:?}"),
        }
    }

    #[test]
    fn a_native_body_without_the_column_gains_the_document_id() {
        let body = native(&[("email", Value::String("a@example.com".into()))]);
        let stored = carry_document_id(&body, "doc-1", "id").expect("native body");
        assert!(crate::data::executor::response_codec::is_native_row(
            &stored
        ));
        let fields = read(&stored);
        assert_eq!(fields.get("id"), Some(&Value::String("doc-1".into())));
        assert_eq!(
            fields.get("email"),
            Some(&Value::String("a@example.com".into()))
        );
    }

    #[test]
    fn a_declared_key_gains_the_document_id_and_id_stays_absent() {
        let body = native(&[("body", Value::String("pen".into()))]);
        let fields = read(&carry_document_id(&body, "pen-1", "sku").expect("native body"));
        assert_eq!(fields.get("sku"), Some(&Value::String("pen-1".into())));
        assert_eq!(fields.get("id"), None);
    }

    #[test]
    fn a_body_naming_its_own_id_is_unchanged() {
        let body = native(&[("id", Value::String("doc-1".into()))]);
        let stored = carry_document_id(&body, "doc-1", "id").expect("native body");
        assert!(matches!(stored, Cow::Borrowed(_)));
    }

    /// A body naming another identity is stored as the client wrote it.
    #[test]
    fn a_body_naming_another_id_keeps_the_clients_field() {
        let body = native(&[
            ("id", Value::String("client-id".into())),
            ("n", Value::Integer(5)),
        ]);
        let stored = carry_document_id(&body, "doc-1", "id").expect("native body");
        assert_eq!(stored.as_ref(), body.as_slice());
    }

    #[test]
    fn a_plain_msgpack_map_gains_the_document_id() {
        let body = msgpack_scan::build_str_map(&[("email", "a@example.com")]);
        let stored = carry_document_id(&body, "doc-1", "id").expect("msgpack map");
        let value = nodedb_types::value_from_msgpack(&stored).expect("decode");
        let Value::Object(fields) = value else {
            panic!("object");
        };
        assert_eq!(fields.get("id"), Some(&Value::String("doc-1".into())));
    }
}
