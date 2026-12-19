// SPDX-License-Identifier: Apache-2.0

//! Document operation implementations for `NativeClient`.

use nodedb_types::columnar::schema::{TS_VALID_FROM, TS_VALID_UNTIL};
use nodedb_types::document::Document;
use nodedb_types::error::{NodeDbError, NodeDbResult};
use nodedb_types::protocol::{NativeResponse, OpCode, TextFields};

use super::core::{NativeClient, with_pooled_conn_request_auth};
use crate::document_identity::is_identity_cell;
use crate::native::connection::check_error;

impl NativeClient {
    /// Get a document by id with an optional per-request actor JWT (`FID_REQUEST_AUTH = 99`).
    pub async fn document_get_with_request_auth(
        &self,
        collection: &str,
        id: &str,
        request_auth: Option<&str>,
    ) -> NodeDbResult<Option<Document>> {
        with_pooled_conn_request_auth!(self, request_auth.is_some(), |conn| {
            match conn
                .send(
                    OpCode::PointGet,
                    TextFields {
                        collection: Some(collection.to_string()),
                        document_id: Some(id.to_string()),
                        request_auth: request_auth.map(str::to_string),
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

    pub(super) async fn document_get_impl(
        &self,
        collection: &str,
        id: &str,
    ) -> NodeDbResult<Option<Document>> {
        self.document_get_with_request_auth(collection, id, None)
            .await
    }

    /// Get a document at an optional system-time (`as_of_ms`) and/or valid-time (`valid_time_ms`)
    /// with an optional per-request actor JWT (`FID_REQUEST_AUTH = 99`).
    pub async fn document_get_as_of_with_request_auth(
        &self,
        collection: &str,
        id: &str,
        as_of_ms: Option<i64>,
        valid_time_ms: Option<i64>,
        request_auth: Option<&str>,
    ) -> NodeDbResult<Option<Document>> {
        with_pooled_conn_request_auth!(self, request_auth.is_some(), |conn| {
            match conn
                .send(
                    OpCode::PointGetAsOf,
                    TextFields {
                        collection: Some(collection.to_string()),
                        document_id: Some(id.to_string()),
                        as_of_ms,
                        valid_at_ms: valid_time_ms,
                        request_auth: request_auth.map(str::to_string),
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

    pub(super) async fn document_get_as_of_impl(
        &self,
        collection: &str,
        id: &str,
        as_of_ms: Option<i64>,
        valid_time_ms: Option<i64>,
    ) -> NodeDbResult<Option<Document>> {
        self.document_get_as_of_with_request_auth(collection, id, as_of_ms, valid_time_ms, None)
            .await
    }

    /// Get a document and its version by id with an optional per-request actor JWT (`FID_REQUEST_AUTH = 99`).
    pub async fn document_get_with_version_and_request_auth(
        &self,
        collection: &str,
        id: &str,
        request_auth: Option<&str>,
    ) -> NodeDbResult<Option<(Document, u64)>> {
        with_pooled_conn_request_auth!(self, request_auth.is_some(), |conn| {
            match conn
                .send(
                    OpCode::PointGetVersioned,
                    TextFields {
                        collection: Some(collection.to_string()),
                        document_id: Some(id.to_string()),
                        request_auth: request_auth.map(str::to_string),
                        ..Default::default()
                    },
                )
                .await
            {
                Ok(resp) => point_get_response_to_versioned_document(collection, id, resp),
                Err(e) => Err(e),
            }
        })
    }

    pub(super) async fn document_get_with_version_impl(
        &self,
        collection: &str,
        id: &str,
    ) -> NodeDbResult<Option<(Document, u64)>> {
        self.document_get_with_version_and_request_auth(collection, id, None)
            .await
    }

    /// Conditionally replace a document if its version matches, with an optional per-request actor JWT.
    pub async fn document_put_if_version_with_request_auth(
        &self,
        collection: &str,
        doc: Document,
        expected_version: u64,
        request_auth: Option<&str>,
    ) -> NodeDbResult<bool> {
        let data = native_document_body(&doc)?;
        with_pooled_conn_request_auth!(self, request_auth.is_some(), |conn| {
            match conn
                .send(
                    OpCode::PointPutIfVersion,
                    TextFields {
                        collection: Some(collection.to_string()),
                        document_id: Some(doc.id.clone()),
                        data: Some(data.clone()),
                        expected_version: Some(expected_version),
                        request_auth: request_auth.map(str::to_string),
                        ..Default::default()
                    },
                )
                .await
            {
                Ok(resp) => point_put_if_version_response_to_bool(collection, &doc.id, &resp),
                Err(e) => Err(e),
            }
        })
    }

    pub(super) async fn document_put_if_version_impl(
        &self,
        collection: &str,
        doc: Document,
        expected_version: u64,
    ) -> NodeDbResult<bool> {
        self.document_put_if_version_with_request_auth(collection, doc, expected_version, None)
            .await
    }

    /// Replace a document's whole field set with an optional per-request actor JWT (`FID_REQUEST_AUTH = 99`).
    pub async fn document_put_with_request_auth(
        &self,
        collection: &str,
        doc: Document,
        request_auth: Option<&str>,
    ) -> NodeDbResult<()> {
        self.send_point_put(collection, &doc, None, None, request_auth)
            .await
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
        self.document_put_with_request_auth(collection, doc, None)
            .await
    }

    /// Replace a document with valid-time bounds and an optional per-request actor JWT (`FID_REQUEST_AUTH = 99`).
    pub async fn document_put_with_valid_time_and_request_auth(
        &self,
        collection: &str,
        doc: Document,
        valid_from_ms: Option<i64>,
        valid_until_ms: Option<i64>,
        request_auth: Option<&str>,
    ) -> NodeDbResult<()> {
        if valid_from_ms.is_none() && valid_until_ms.is_none() {
            return self
                .document_put_with_request_auth(collection, doc, request_auth)
                .await;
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
        self.send_point_put(
            collection,
            &doc,
            valid_from_ms,
            valid_until_ms,
            request_auth,
        )
        .await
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
        self.document_put_with_valid_time_and_request_auth(
            collection,
            doc,
            valid_from_ms,
            valid_until_ms,
            None,
        )
        .await
    }

    /// Send one `PointPut` of `doc` with the given valid bounds.
    async fn send_point_put(
        &self,
        collection: &str,
        doc: &Document,
        valid_from_ms: Option<i64>,
        valid_until_ms: Option<i64>,
        request_auth: Option<&str>,
    ) -> NodeDbResult<()> {
        let data = native_document_body(doc)?;
        with_pooled_conn_request_auth!(self, request_auth.is_some(), |conn| {
            match conn
                .send(
                    OpCode::PointPut,
                    TextFields {
                        collection: Some(collection.to_string()),
                        document_id: Some(doc.id.clone()),
                        data: Some(data.clone()),
                        valid_from_ms,
                        valid_until_ms,
                        request_auth: request_auth.map(str::to_string),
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

    /// Delete a document by id with an optional per-request actor JWT (`FID_REQUEST_AUTH = 99`).
    pub async fn document_delete_with_request_auth(
        &self,
        collection: &str,
        id: &str,
        request_auth: Option<&str>,
    ) -> NodeDbResult<()> {
        with_pooled_conn_request_auth!(self, request_auth.is_some(), |conn| {
            match conn
                .send(
                    OpCode::PointDelete,
                    TextFields {
                        collection: Some(collection.to_string()),
                        document_id: Some(id.to_string()),
                        request_auth: request_auth.map(str::to_string),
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
        self.document_delete_with_request_auth(collection, id, None)
            .await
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

fn point_get_response_to_versioned_document(
    collection: &str,
    id: &str,
    resp: NativeResponse,
) -> NodeDbResult<Option<(Document, u64)>> {
    let version = resp.version;
    let Some(doc) = point_get_response_to_document(collection, id, resp)? else {
        return Ok(None);
    };
    let version = version.ok_or_else(|| {
        malformed(
            collection,
            id,
            "versioned point get response missing version field",
        )
    })?;
    Ok(Some((doc, version)))
}

fn point_put_if_version_response_to_bool(
    collection: &str,
    id: &str,
    resp: &NativeResponse,
) -> NodeDbResult<bool> {
    check_error(resp)?;
    match resp.rows_affected {
        Some(1) => Ok(true),
        Some(0) => Ok(false),
        other => Err(NodeDbError::serialization(
            "native",
            format!(
                "document_put_if_version response for '{collection}'/'{id}': \
                 expected rows_affected 0 or 1, got {other:?}"
            ),
        )),
    }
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
#[path = "document_tests.rs"]
mod tests;
