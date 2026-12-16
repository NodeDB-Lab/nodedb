// SPDX-License-Identifier: Apache-2.0

//! Vector operation implementations for `NativeClient`.

use std::collections::HashSet;

use nodedb_types::document::Document;
use nodedb_types::error::{NodeDbError, NodeDbResult};
use nodedb_types::filter::MetadataFilter;
use nodedb_types::protocol::{OpCode, TextFields};
use nodedb_types::result::SearchResult;
use nodedb_types::value::Value;

use super::core::{NativeClient, with_pooled_conn};
use crate::native::connection::check_error;
use crate::row_decode::search_hit::DISTANCE_COLUMN;
use crate::row_decode::{HitSource, decode_search_hits};
use crate::sql_escape::{quote_identifier, quote_string_literal};

impl NativeClient {
    pub(super) async fn vector_search_impl(
        &self,
        collection: &str,
        query: &[f32],
        k: usize,
        filter: Option<&MetadataFilter>,
        allowed_ids: Option<&HashSet<String>>,
    ) -> NodeDbResult<Vec<SearchResult>> {
        // An empty allowed set admits no candidate.
        if allowed_ids.is_some_and(HashSet::is_empty) {
            return Ok(Vec::new());
        }
        let request = build_vector_search_request(collection, query, k, filter, allowed_ids)?;
        let resp = with_pooled_conn!(self, |conn| {
            match conn.send(OpCode::VectorSearch, request.clone()).await {
                Ok(resp) => {
                    // An error frame carries no rows; parsed unchecked it would read as
                    // "the search matched nothing".
                    check_error(&resp).map(|()| resp)
                }
                Err(e) => Err(e),
            }
        })?;
        decode_search_hits(
            &HitSource {
                op: "vector_search",
                collection,
                score_column: DISTANCE_COLUMN,
            },
            resp.columns.as_deref().unwrap_or_default(),
            resp.rows.as_deref().unwrap_or_default(),
        )
    }

    /// Upsert `embedding` and the metadata fields as the row `id`.
    /// `field_name` names the vector column. An empty name is the
    /// collection's default vector column.
    pub(super) async fn vector_insert_impl(
        &self,
        collection: &str,
        field_name: &str,
        id: &str,
        embedding: &[f32],
        metadata: Option<Document>,
    ) -> NodeDbResult<()> {
        let request = build_vector_insert_request(collection, field_name, id, embedding, metadata)?;
        with_pooled_conn!(self, |conn| {
            match conn.send(OpCode::VectorInsert, request.clone()).await {
                Ok(resp) => check_error(&resp),
                Err(e) => Err(e),
            }
        })
    }

    pub(super) async fn vector_delete_impl(&self, collection: &str, id: &str) -> NodeDbResult<()> {
        let key = self.identity_column(collection).await?;
        let sql = build_vector_delete_sql(collection, &key, id);
        self.query(&sql).await?;
        Ok(())
    }
}

fn build_vector_delete_sql(collection: &str, key: &str, id: &str) -> String {
    format!(
        "DELETE FROM {} WHERE {} = {}",
        quote_identifier(collection),
        quote_identifier(key),
        quote_string_literal(id),
    )
}

/// Build the `TextFields` payload for an `OpCode::VectorInsert` row write.
///
/// The metadata fields travel in `data` as a native object, so every field
/// keeps its exact type: a Decimal with its scale, a UUID, an instant, bytes.
/// No metadata sends an empty object, so the request is always a row write.
pub(super) fn build_vector_insert_request(
    collection: &str,
    field_name: &str,
    id: &str,
    embedding: &[f32],
    metadata: Option<Document>,
) -> NodeDbResult<TextFields> {
    let fields = metadata.map(|d| d.fields).unwrap_or_default();
    let data = zerompk::to_msgpack_vec(&Value::Object(fields)).map_err(|e| {
        NodeDbError::serialization("msgpack", format!("vector_insert metadata: {e}"))
    })?;
    Ok(TextFields {
        collection: Some(collection.to_string()),
        document_id: Some(id.to_string()),
        vector: Some(embedding.to_vec()),
        field_name: (!field_name.is_empty()).then(|| field_name.to_string()),
        data: Some(data),
        ..Default::default()
    })
}

/// Build the `TextFields` payload for an `OpCode::VectorSearch` request.
///
/// A non-`None` `MetadataFilter` travels as MessagePack in
/// `TextFields::filters`. The server plans it as the `WHERE` a pgwire
/// client renders from the same filter, so it narrows the candidates
/// before the top-k cut.
///
/// `allowed_ids` travel sorted in `TextFields::allowed_ids`. The server
/// lowers them to the candidate bitmap the index search honors.
pub(super) fn build_vector_search_request(
    collection: &str,
    query: &[f32],
    k: usize,
    filter: Option<&MetadataFilter>,
    allowed_ids: Option<&HashSet<String>>,
) -> NodeDbResult<TextFields> {
    // Serialization failure here must surface to the caller. Dropping
    // the filter and sending the request anyway would send the query
    // to the server without the caller's predicate — exactly the
    // silent-drop pattern this client guards against.
    let filters_bytes = match filter {
        Some(f) => Some(zerompk::to_msgpack_vec(f).map_err(|e| {
            NodeDbError::serialization("msgpack", format!("vector_search metadata filter: {e}"))
        })?),
        None => None,
    };
    let top_k = u32::try_from(k)
        .map_err(|_| NodeDbError::bad_request(format!("top_k value {k} exceeds wire u32 range")))?;
    let allowed_ids = allowed_ids.map(|ids| {
        let mut ids: Vec<String> = ids.iter().cloned().collect();
        ids.sort();
        ids
    });
    Ok(TextFields {
        collection: Some(collection.to_string()),
        query_vector: Some(query.to_vec()),
        top_k: Some(top_k),
        filters: filters_bytes,
        allowed_ids,
        ..Default::default()
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use nodedb_types::error::ErrorCode;
    use nodedb_types::protocol::{
        CAP_MSGPACK, CAP_STREAMING, FRAME_HEADER_LEN, HelloAckFrame, HelloFrame, Limits,
        NativeRequest, NativeResponse, OpCode, RequestFields,
    };
    use nodedb_types::result::QueryResult;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio::sync::Mutex as TokioMutex;

    use super::*;
    use crate::native::builder::ConnectionBuilder;
    use crate::traits::NodeDb;

    #[test]
    fn vector_search_request_rejects_oversized_top_k() {
        if usize::BITS > 32 {
            let err =
                build_vector_search_request("docs", &[0.1], (u32::MAX as usize) + 1, None, None)
                    .expect_err("top_k > u32::MAX must error");
            assert_eq!(err.code(), ErrorCode::BAD_REQUEST);
        }
    }

    #[test]
    fn vector_insert_request_carries_typed_metadata() {
        let mut doc = Document::new("ignored");
        doc.set(
            "price",
            Value::Decimal("12.50".parse().expect("decimal literal")),
        );
        doc.set(
            "uid",
            Value::Uuid("550e8400-e29b-41d4-a716-446655440000".into()),
        );
        doc.set("blob", Value::Bytes(vec![0x01, 0xff]));
        let expected = Value::Object(doc.fields.clone());
        let req = build_vector_insert_request("vecs", "img", "v1", &[0.5, 1.0], Some(doc))
            .expect("request builds");
        assert_eq!(req.collection.as_deref(), Some("vecs"));
        assert_eq!(req.document_id.as_deref(), Some("v1"));
        assert_eq!(req.vector.as_deref(), Some(&[0.5f32, 1.0][..]));
        assert_eq!(req.field_name.as_deref(), Some("img"));
        let body = req.data.expect("metadata travels in data");
        let decoded: Value = zerompk::from_msgpack(&body).expect("native object");
        assert_eq!(decoded, expected);
    }

    #[test]
    fn vector_insert_request_without_metadata_is_an_empty_row() {
        let req =
            build_vector_insert_request("vecs", "", "v1", &[0.5], None).expect("request builds");
        assert!(req.field_name.is_none(), "empty names the default column");
        let decoded: Value =
            zerompk::from_msgpack(&req.data.expect("data")).expect("native object");
        assert_eq!(decoded, Value::Object(Default::default()));
    }

    // Trait-contract enforcement. A request envelope that omits the
    // caller-supplied filter bytes is the silent-drop pattern these
    // tests guard against — the server would answer without the
    // caller's predicate, returning data from the wrong scope.

    #[test]
    fn vector_search_request_without_filter_omits_filter_bytes() {
        let req = build_vector_search_request("docs", &[0.1, 0.2], 5, None, None)
            .expect("no-filter request must build");
        assert!(req.allowed_ids.is_none(), "no restriction sends no ids");
        assert_eq!(req.collection.as_deref(), Some("docs"));
        assert_eq!(req.query_vector.as_deref(), Some(&[0.1f32, 0.2][..]));
        assert_eq!(req.top_k, Some(5));
        assert!(
            req.filters.is_none(),
            "no-filter case must leave TextFields::filters empty"
        );
    }

    #[test]
    fn vector_search_request_serializes_metadata_filter() {
        let filter = MetadataFilter::eq("category", Value::String("ai".into()));
        let req = build_vector_search_request("docs", &[0.1], 3, Some(&filter), None)
            .expect("derived-Serialize MetadataFilter must encode");
        let bytes = req.filters.expect("non-None filter must produce bytes");
        let decoded: MetadataFilter =
            zerompk::from_msgpack(&bytes).expect("filter bytes are a MessagePack MetadataFilter");
        assert_eq!(decoded, filter);
    }

    #[test]
    fn vector_search_request_carries_allowed_ids_sorted() {
        let ids: HashSet<String> = ["b", "a"].iter().map(|s| s.to_string()).collect();
        let req = build_vector_search_request("docs", &[0.1], 3, None, Some(&ids))
            .expect("allowed ids must encode");
        assert_eq!(
            req.allowed_ids,
            Some(vec!["a".to_string(), "b".to_string()])
        );
    }

    #[test]
    fn vector_delete_sql_quotes_custom_identity_column_and_id() {
        assert_eq!(
            build_vector_delete_sql("docs", "sku", "a'b"),
            "DELETE FROM \"docs\" WHERE \"sku\" = 'a''b'"
        );
    }

    #[tokio::test]
    async fn vector_delete_resolves_custom_identity_column_over_native_wire() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr").to_string();
        let recorded_sql = Arc::new(TokioMutex::new(Vec::<String>::new()));
        let srv_sql = Arc::clone(&recorded_sql);

        tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.expect("accept");
            let mut hello = [0u8; HelloFrame::WIRE_SIZE];
            if sock.read_exact(&mut hello).await.is_err() {
                return;
            }
            let ack = HelloAckFrame {
                proto_version: 1,
                capabilities: CAP_STREAMING | CAP_MSGPACK,
                server_version: "NodeDB/mock".into(),
                limits: Limits::default(),
            };
            if sock.write_all(&ack.encode()).await.is_err() || sock.flush().await.is_err() {
                return;
            }

            loop {
                let mut len_buf = [0u8; FRAME_HEADER_LEN];
                if sock.read_exact(&mut len_buf).await.is_err() {
                    return;
                }
                let len = u32::from_be_bytes(len_buf) as usize;
                let mut payload = vec![0u8; len];
                if sock.read_exact(&mut payload).await.is_err() {
                    return;
                }
                let Ok(req) = zerompk::from_msgpack::<NativeRequest>(&payload) else {
                    return;
                };
                let fields = match req.fields {
                    RequestFields::Text(f) => f,
                    #[allow(unreachable_patterns)]
                    _ => return,
                };
                let resp = match req.op {
                    OpCode::Auth => NativeResponse::ok(req.seq),
                    OpCode::Sql => {
                        let sql = fields.sql.unwrap_or_default();
                        srv_sql.lock().await.push(sql.clone());
                        if sql == "DESCRIBE \"docs\"" {
                            NativeResponse::from_query_result(
                                req.seq,
                                QueryResult {
                                    columns: vec!["field".into(), "primary_key".into()],
                                    rows: vec![
                                        vec![Value::String("id".into()), Value::Bool(false)],
                                        vec![Value::String("sku".into()), Value::Bool(true)],
                                    ],
                                    rows_affected: 0,
                                    command: None,
                                },
                                0,
                            )
                        } else {
                            NativeResponse::ok(req.seq)
                        }
                    }
                    _ => NativeResponse::ok(req.seq),
                };
                let bytes = zerompk::to_msgpack_vec(&resp).expect("encode resp");
                let hdr = (bytes.len() as u32).to_be_bytes();
                if sock.write_all(&hdr).await.is_err()
                    || sock.write_all(&bytes).await.is_err()
                    || sock.flush().await.is_err()
                {
                    return;
                }
            }
        });

        let client = ConnectionBuilder::new(addr)
            .username("test")
            .build()
            .expect("build");
        client
            .vector_delete("docs", "v1")
            .await
            .expect("vector_delete succeeds");

        let sqls = recorded_sql.lock().await;
        assert_eq!(
            *sqls,
            vec![
                "DESCRIBE \"docs\"".to_string(),
                "DELETE FROM \"docs\" WHERE \"sku\" = 'v1'".to_string(),
            ]
        );
    }
}
