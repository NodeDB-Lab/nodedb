// SPDX-License-Identifier: BUSL-1.1

//! The stored body of a schemaless document written over the native protocol.
//!
//! SQL reads a schemaless row's identity from its identity column: the
//! declared primary key, else `id`. A native write keys the row by the
//! document id it carries, so the stored body names that id under the
//! identity column. A strict row reads its identity from its primary-key
//! column, so a native write stores the document id there.

use nodedb_types::columnar::DocumentMode;
use nodedb_types::{CollectionType, DEFAULT_IDENTITY_COLUMN, ROWID_COLUMN, Value};

/// Where a native keyed write stores its document id in the row body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum BodyIdentity {
    /// A schemaless body names the id under this column as a string.
    Schemaless(String),
    /// A strict body names the id under this primary-key column. The column
    /// type coerces the id when the row is encoded.
    Strict(String),
    /// A strict collection keyed by `_rowid`. Its rows take their identity
    /// from the surrogate, so no client document id can name one.
    StrictRowid,
    /// A KV or columnar collection. Its body carries no document identity.
    Unkeyed,
}

impl BodyIdentity {
    /// The identity rule of a collection of `collection_type`.
    /// `declared_primary_key` names a schemaless collection's declared key.
    pub(super) fn of(
        collection_type: Option<&CollectionType>,
        declared_primary_key: Option<String>,
    ) -> Self {
        match collection_type {
            None | Some(CollectionType::Document(DocumentMode::Schemaless)) => {
                Self::Schemaless(identity_column(declared_primary_key))
            }
            Some(CollectionType::Document(DocumentMode::Strict(schema))) => {
                match schema.columns.iter().find(|column| column.primary_key) {
                    Some(column) if column.name != ROWID_COLUMN => {
                        Self::Strict(column.name.clone())
                    }
                    Some(_) | None => Self::StrictRowid,
                }
            }
            Some(CollectionType::KeyValue(_) | CollectionType::Columnar(_)) => Self::Unkeyed,
        }
    }

    /// `body` as the stored body of document `doc_id` in `collection`.
    pub(super) fn apply(
        &self,
        collection: &str,
        body: &[u8],
        doc_id: &str,
    ) -> crate::Result<Vec<u8>> {
        match self {
            Self::Schemaless(column) => identified_body(body, doc_id, column),
            Self::Strict(column) => identified_strict_body(body, doc_id, column),
            Self::StrictRowid => Err(crate::Error::BadRequest {
                detail: format!(
                    "document '{doc_id}': strict collection '{collection}' declares no PRIMARY \
                     KEY, so its rows take their identity from '{ROWID_COLUMN}'. Declare a \
                     PRIMARY KEY to write by document id, or insert the row with SQL INSERT."
                ),
            }),
            Self::Unkeyed => Ok(body.to_vec()),
        }
    }
}

/// `body` as a strict row body that carries `doc_id` under the primary-key
/// `column`.
///
/// A body `column` value whose key form is not `doc_id` is refused. The key
/// form is the string a stored row's identity reads, so an integer key `5`
/// names document `"5"`.
fn identified_strict_body(body: &[u8], doc_id: &str, column: &str) -> crate::Result<Vec<u8>> {
    let from_json;
    let bytes = if crate::data::executor::response_codec::is_native_row(body)
        || nodedb_query::msgpack_scan::map_header(body, 0).is_some()
    {
        body
    } else {
        let json: serde_json::Value =
            sonic_rs::from_slice(body).map_err(|e| crate::Error::BadRequest {
                detail: format!(
                    "document '{doc_id}': body is neither a MessagePack map nor JSON text: {e}"
                ),
            })?;
        if !json.is_object() {
            return Err(crate::Error::BadRequest {
                detail: format!("document '{doc_id}': body must be an object, got {json}"),
            });
        }
        from_json =
            nodedb_types::json_to_msgpack(&json).map_err(|e| crate::Error::Serialization {
                format: "msgpack".into(),
                detail: format!("document '{doc_id}': body encode failed: {e}"),
            })?;
        from_json.as_slice()
    };
    let Value::Object(mut fields) =
        nodedb_types::object_msgpack::decode_object(bytes).map_err(|e| {
            crate::Error::BadRequest {
                detail: format!("document '{doc_id}': body does not decode: {e}"),
            }
        })?
    else {
        return Err(crate::Error::BadRequest {
            detail: format!("document '{doc_id}': body is not an object"),
        });
    };
    match fields.get(column) {
        Some(value) => {
            if nodedb_types::value_to_pk_string(value).as_deref() != Some(doc_id) {
                return Err(id_mismatch(doc_id, column, &format!("{value:?}")));
            }
        }
        None => {
            fields.insert(column.to_string(), Value::String(doc_id.to_string()));
        }
    }
    zerompk::to_msgpack_vec(&Value::Object(fields)).map_err(|e| crate::Error::Serialization {
        format: "msgpack".into(),
        detail: format!("document '{doc_id}': strict body encode failed: {e}"),
    })
}

/// Whether a collection stores schemaless document bodies. A collection the
/// catalog does not hold defaults to a schemaless document collection.
pub(super) fn stores_schemaless_bodies(collection_type: Option<&CollectionType>) -> bool {
    collection_type.is_none_or(CollectionType::is_schemaless)
}

/// The identity column of a schemaless collection: its declared primary key,
/// else `id`. The planner resolves a schemaless collection's key by the same
/// rule.
pub(super) fn identity_column(declared_primary_key: Option<String>) -> String {
    declared_primary_key.unwrap_or_else(|| DEFAULT_IDENTITY_COLUMN.to_string())
}

/// `body` as a MessagePack body that carries `doc_id` under `column`.
///
/// `body` is a native object `[7, {field: <tagged value>}]`, a plain
/// MessagePack map or JSON object text. A native body keeps every field's
/// exact type and stays native. A body `column` field that is not the string
/// `doc_id` is refused: the row is keyed by `doc_id`, so SQL and key reads
/// would disagree on which document the row is.
pub(super) fn identified_body(body: &[u8], doc_id: &str, column: &str) -> crate::Result<Vec<u8>> {
    if crate::data::executor::response_codec::is_native_row(body) {
        return identified_native_body(body, doc_id, column);
    }
    if nodedb_query::msgpack_scan::map_header(body, 0).is_some() {
        if let Some((start, end)) = nodedb_query::msgpack_scan::extract_field(body, 0, column) {
            let cell = body
                .get(start..end)
                .ok_or_else(|| crate::Error::BadRequest {
                    detail: format!("document '{doc_id}': body field '{column}' is truncated"),
                })?;
            let value =
                nodedb_types::value_from_msgpack(cell).map_err(|e| crate::Error::BadRequest {
                    detail: format!(
                        "document '{doc_id}': body field '{column}' does not decode: {e}"
                    ),
                })?;
            check_body_id(&value, doc_id, column)?;
            return Ok(body.to_vec());
        }
        return Ok(nodedb_query::msgpack_scan::inject_str_field(
            body, column, doc_id,
        ));
    }
    let json: serde_json::Value =
        sonic_rs::from_slice(body).map_err(|e| crate::Error::BadRequest {
            detail: format!(
                "document '{doc_id}': body is neither a MessagePack map nor JSON text: {e}"
            ),
        })?;
    identified_json_body(json, doc_id, column)
}

/// A native object body that carries `doc_id` under `column`, still native.
fn identified_native_body(body: &[u8], doc_id: &str, column: &str) -> crate::Result<Vec<u8>> {
    let Value::Object(mut fields) =
        nodedb_types::object_msgpack::decode_object(body).map_err(|e| {
            crate::Error::BadRequest {
                detail: format!("document '{doc_id}': native body does not decode: {e}"),
            }
        })?
    else {
        return Err(crate::Error::BadRequest {
            detail: format!("document '{doc_id}': native body is not an object"),
        });
    };
    match fields.get(column) {
        Some(value) => check_body_id(value, doc_id, column)?,
        None => {
            fields.insert(column.to_string(), Value::String(doc_id.to_string()));
        }
    }
    zerompk::to_msgpack_vec(&Value::Object(fields)).map_err(|e| crate::Error::Serialization {
        format: "msgpack".into(),
        detail: format!("document '{doc_id}': native body encode failed: {e}"),
    })
}

/// A JSON object as a MessagePack map that carries `doc_id` under `column`.
///
/// A non-object is refused: a document's fields are a map. A body `column`
/// field that is not the string `doc_id` is refused. Numbers keep their exact
/// value: an unsigned integer above `i64::MAX` stays an unsigned MessagePack
/// integer.
pub(super) fn identified_json_body(
    json: serde_json::Value,
    doc_id: &str,
    column: &str,
) -> crate::Result<Vec<u8>> {
    let Some(object) = json.as_object() else {
        return Err(crate::Error::BadRequest {
            detail: format!("document '{doc_id}': body must be an object, got {json}"),
        });
    };
    if let Some(id) = object.get(column) {
        match id {
            serde_json::Value::String(s) if s == doc_id => {}
            other => {
                return Err(id_mismatch(doc_id, column, &other.to_string()));
            }
        }
    }
    let map = nodedb_types::json_to_msgpack(&json).map_err(|e| crate::Error::Serialization {
        format: "msgpack".into(),
        detail: format!("document '{doc_id}': body encode failed: {e}"),
    })?;
    Ok(nodedb_query::msgpack_scan::inject_str_field(
        &map, column, doc_id,
    ))
}

/// Refuse a decoded body identity that is not the string `doc_id`.
pub(super) fn check_body_id(value: &Value, doc_id: &str, column: &str) -> crate::Result<()> {
    match value {
        Value::String(s) if s == doc_id => Ok(()),
        other => Err(id_mismatch(doc_id, column, &format!("{other:?}"))),
    }
}

fn id_mismatch(doc_id: &str, column: &str, body_id: &str) -> crate::Error {
    crate::Error::BadRequest {
        detail: format!(
            "document '{doc_id}': body field '{column}' holds {body_id}, which differs from \
             the document id '{doc_id}'; '{column}' is the collection's identity column; \
             remove the field or set it to the document id"
        ),
    }
}

#[cfg(test)]
#[path = "document_identity_tests.rs"]
mod tests;
