// SPDX-License-Identifier: Apache-2.0

//! Document operation implementations for `NativeClient`.

use nodedb_types::columnar::schema::{TS_VALID_FROM, TS_VALID_UNTIL};
use nodedb_types::document::Document;
use nodedb_types::error::{NodeDbError, NodeDbResult};
use nodedb_types::protocol::{NativeResponse, OpCode, TextFields};

use super::core::{NativeClient, with_pooled_conn};
use crate::document_identity::is_identity_cell;
use crate::native::connection::check_error;

impl NativeClient {
    pub(super) async fn document_get_impl(
        &self,
        collection: &str,
        id: &str,
    ) -> NodeDbResult<Option<Document>> {
        with_pooled_conn!(self, |conn| {
            match conn
                .send(
                    OpCode::PointGet,
                    TextFields {
                        collection: Some(collection.to_string()),
                        document_id: Some(id.to_string()),
                        ..Default::default()
                    },
                )
                .await
            {
                Ok(resp) => point_get_response_to_document(collection, id, resp),
                Err(e) => Err(e),
            }
        })
    }

    /// Replace the document's whole field set, creating it when absent.
    ///
    /// The server owns the identity column: it writes `doc.id` under the
    /// collection's key and refuses a field there that names another id.
    /// The body is a native object, so every field keeps its exact type.
    pub(super) async fn document_put_impl(
        &self,
        collection: &str,
        doc: Document,
    ) -> NodeDbResult<()> {
        self.send_point_put(collection, &doc, None, None).await
    }

    /// Replace the document's whole field set, valid over
    /// `[valid_from_ms, valid_until_ms)`.
    ///
    /// The bounds travel as typed `PointPut` fields, and the server applies
    /// the INSERT valid-time rule to them. Neither bound makes this
    /// `document_put`. A document that names `_ts_valid_from` or
    /// `_ts_valid_until` as a field is refused.
    pub(super) async fn document_put_with_valid_time_impl(
        &self,
        collection: &str,
        doc: Document,
        valid_from_ms: Option<i64>,
        valid_until_ms: Option<i64>,
    ) -> NodeDbResult<()> {
        if valid_from_ms.is_none() && valid_until_ms.is_none() {
            return self.document_put_impl(collection, doc).await;
        }
        if let Some(column) = [TS_VALID_FROM, TS_VALID_UNTIL]
            .into_iter()
            .find(|column| doc.fields.contains_key(*column))
        {
            return Err(NodeDbError::bad_request(format!(
                "document_put_with_valid_time '{collection}'/'{}': field '{column}' \
                 is a valid-time column. Pass the bound as an argument and remove the field.",
                doc.id
            )));
        }
        self.send_point_put(collection, &doc, valid_from_ms, valid_until_ms)
            .await
    }

    /// Send one `PointPut` of `doc` with the given valid bounds.
    async fn send_point_put(
        &self,
        collection: &str,
        doc: &Document,
        valid_from_ms: Option<i64>,
        valid_until_ms: Option<i64>,
    ) -> NodeDbResult<()> {
        let data = native_document_body(doc)?;
        with_pooled_conn!(self, |conn| {
            match conn
                .send(
                    OpCode::PointPut,
                    TextFields {
                        collection: Some(collection.to_string()),
                        document_id: Some(doc.id.clone()),
                        data: Some(data.clone()),
                        valid_from_ms,
                        valid_until_ms,
                        ..Default::default()
                    },
                )
                .await
            {
                Ok(resp) => check_error(&resp),
                Err(e) => Err(e),
            }
        })
    }

    pub(super) async fn document_delete_impl(
        &self,
        collection: &str,
        id: &str,
    ) -> NodeDbResult<()> {
        with_pooled_conn!(self, |conn| {
            match conn
                .send(
                    OpCode::PointDelete,
                    TextFields {
                        collection: Some(collection.to_string()),
                        document_id: Some(id.to_string()),
                        ..Default::default()
                    },
                )
                .await
            {
                Ok(resp) => check_error(&resp),
                Err(e) => Err(e),
            }
        })
    }
}

/// Interpret a `PointGet` response frame as "the document" or "no such
/// document".
///
/// The server answers a point get in exactly one of two shapes:
///
/// * **hit** — one row, with `columns` naming the stored document's fields
///   and the row holding one already-typed cell per column, in the same
///   order. Field structure is preserved (nested objects and arrays arrive
///   as `Value::Object` / `Value::Array`), so the document is rebuilt by
///   zipping the two lists; there is no JSON text to re-parse.
/// * **miss** — no rows at all. The Data Plane replies with an empty payload
///   for an absent row, and an empty payload shapes into a frame with no
///   rows, so absence is carried by the frame's structure rather than by any
///   sentinel cell value a real document could also hold.
///
/// A frame matching neither shape is a protocol fault and is reported as
/// one, naming the collection, the id, and what actually arrived. Returning
/// a field-less `Document` there would hand the caller data the server never
/// sent, indistinguishable from a genuinely empty stored document.
fn point_get_response_to_document(
    collection: &str,
    id: &str,
    resp: NativeResponse,
) -> NodeDbResult<Option<Document>> {
    // An error frame arrives as a successful `send`. Left unchecked it has
    // no rows and would be read as "document absent".
    check_error(&resp)?;

    let columns = resp.columns.unwrap_or_default();
    let mut rows = resp.rows.unwrap_or_default().into_iter();

    let Some(row) = rows.next() else {
        return Ok(None);
    };
    let extra = rows.count();
    if extra > 0 {
        return Err(malformed(
            collection,
            id,
            format!("expected at most one row, got {}", extra + 1),
        ));
    }
    if columns.len() != row.len() {
        return Err(malformed(
            collection,
            id,
            format!(
                "row has {} cells but the frame names {} columns",
                row.len(),
                columns.len()
            ),
        ));
    }

    let mut doc = Document::new(id);
    for (name, value) in columns.into_iter().zip(row) {
        if !is_identity_cell(&name, &value, id) {
            doc.set(name, value);
        }
    }
    Ok(Some(doc))
}

/// The PointPut body of `doc`: its fields as one native object
/// `[7, {field: <tagged value>}]`.
///
/// A native object keeps every field's exact type, which the server decodes
/// typed and stores as it came. JSON text would turn a Decimal into a string,
/// bytes into a number array, and a UUID or an instant into plain text.
fn native_document_body(doc: &Document) -> NodeDbResult<Vec<u8>> {
    zerompk::to_msgpack_vec(&nodedb_types::Value::Object(doc.fields.clone()))
        .map_err(|e| NodeDbError::serialization("msgpack", format!("doc serialize: {e}")))
}

fn malformed(collection: &str, id: &str, detail: impl std::fmt::Display) -> NodeDbError {
    NodeDbError::serialization(
        "native",
        format!("document_get response for '{collection}'/'{id}': {detail}"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The put body is a native object holding every field typed: a Decimal
    /// with its scale, a UUID, an instant and bytes.
    #[test]
    fn the_put_body_is_a_native_object_of_typed_fields() {
        use nodedb_types::Value;

        let mut doc = Document::new("d1");
        doc.set("price", Value::Decimal("12.50".parse().unwrap()));
        doc.set(
            "uid",
            Value::Uuid("550e8400-e29b-41d4-a716-446655440000".into()),
        );
        doc.set(
            "at",
            Value::DateTime(nodedb_types::NdbDateTime::from_micros(
                1_700_000_000_000_000,
            )),
        );
        doc.set("blob", Value::Bytes(vec![0, 255]));
        let body = native_document_body(&doc).expect("body encodes");
        assert_eq!(
            body[..2],
            [0x92, 0x07],
            "a native object opens with its tag"
        );
        assert_eq!(
            nodedb_types::object_msgpack::decode_object(&body).expect("body decodes"),
            Value::Object(doc.fields)
        );
    }
    use nodedb_types::protocol::ResponseStatus;
    use nodedb_types::value::Value;

    fn hit(columns: &[&str], cells: Vec<Value>) -> NativeResponse {
        let mut resp = NativeResponse::ok(1);
        resp.columns = Some(columns.iter().map(|c| (*c).to_string()).collect());
        resp.rows = Some(vec![cells]);
        resp
    }

    #[test]
    fn hit_rebuilds_every_field_with_its_wire_type() {
        let resp = hit(
            &["name", "age", "active"],
            vec![
                Value::String("alice".into()),
                Value::Integer(30),
                Value::Bool(true),
            ],
        );

        let doc = point_get_response_to_document("users", "u-1", resp)
            .expect("a well-formed hit must parse")
            .expect("a hit must yield a document");

        assert_eq!(doc.id, "u-1");
        assert_eq!(doc.get("name"), Some(&Value::String("alice".into())));
        assert_eq!(doc.get("age"), Some(&Value::Integer(30)));
        assert_eq!(doc.get("active"), Some(&Value::Bool(true)));
    }

    #[test]
    fn the_stored_identity_cell_is_the_document_id_not_a_field() {
        let resp = hit(
            &["id", "name"],
            vec![Value::String("u-1".into()), Value::String("alice".into())],
        );
        let doc = point_get_response_to_document("users", "u-1", resp)
            .expect("a well-formed hit must parse")
            .expect("a hit must yield a document");
        assert_eq!(doc.id, "u-1");
        assert_eq!(doc.fields.len(), 1);
        assert_eq!(doc.get("name"), Some(&Value::String("alice".into())));
    }

    #[test]
    fn hit_preserves_nested_structure() {
        let mut inner = std::collections::HashMap::new();
        inner.insert("city".to_string(), Value::String("KL".into()));
        let resp = hit(&["address"], vec![Value::Object(inner)]);

        let doc = point_get_response_to_document("users", "u-1", resp)
            .expect("a well-formed hit must parse")
            .expect("a hit must yield a document");

        match doc.get("address") {
            Some(Value::Object(obj)) => {
                assert_eq!(obj.get("city"), Some(&Value::String("KL".into())));
            }
            other => panic!("nested object must survive the wire, got {other:?}"),
        }
    }

    #[test]
    fn miss_yields_none_not_an_error() {
        // The absent-row frame: OK status, no rows, no columns.
        let resp = NativeResponse::ok(1);
        assert_eq!(
            point_get_response_to_document("users", "missing", resp)
                .expect("a miss is not a fault"),
            None
        );
    }

    #[test]
    fn empty_row_list_yields_none() {
        let mut resp = NativeResponse::ok(1);
        resp.columns = Some(Vec::new());
        resp.rows = Some(Vec::new());
        assert_eq!(
            point_get_response_to_document("users", "missing", resp)
                .expect("a miss is not a fault"),
            None
        );
    }

    #[test]
    fn error_frame_is_an_error_not_a_miss() {
        let resp = NativeResponse::error(1, "42P01", "collection 'users' not found");
        assert_eq!(resp.status, ResponseStatus::Error);
        let err = point_get_response_to_document("users", "u-1", resp)
            .expect_err("a server error must never be reported as an absent document");
        assert!(err.to_string().contains("not found"));
    }

    #[test]
    fn cell_count_mismatch_errors_instead_of_inventing_a_document() {
        // One named column, two cells: the frame cannot be mapped to fields.
        let resp = hit(&["name"], vec![Value::Integer(0), Value::Integer(1)]);
        let err = point_get_response_to_document("users", "u-1", resp)
            .expect_err("a shape the client cannot map must be an error");
        let msg = err.to_string();
        assert!(
            msg.contains("users"),
            "error must name the collection: {msg}"
        );
        assert!(msg.contains("u-1"), "error must name the id: {msg}");
        assert!(msg.contains("cells"), "error must say what arrived: {msg}");
    }

    #[test]
    fn multi_row_frame_errors_instead_of_taking_the_first() {
        let mut resp = hit(&["name"], vec![Value::String("alice".into())]);
        resp.rows = Some(vec![
            vec![Value::String("alice".into())],
            vec![Value::String("bob".into())],
        ]);
        let err = point_get_response_to_document("users", "u-1", resp)
            .expect_err("a point get must never silently pick one of several rows");
        assert!(err.to_string().contains("one row"));
    }

    #[test]
    fn document_with_no_fields_is_a_hit_not_a_miss() {
        // A stored document that has no fields arrives as one row with zero
        // cells — still a row, so it must not collapse into `Ok(None)`.
        let resp = hit(&[], Vec::new());
        let doc = point_get_response_to_document("users", "u-1", resp)
            .expect("an empty document is a well-formed hit")
            .expect("a row present means the document exists");
        assert_eq!(doc.id, "u-1");
        assert!(doc.fields.is_empty());
    }
}
