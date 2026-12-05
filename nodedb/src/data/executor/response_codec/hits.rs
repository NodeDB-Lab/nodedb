// SPDX-License-Identifier: BUSL-1.1

//! Response row structs for the search / graph / array execution paths.
//!
//! Most types use `#[derive(zerompk::ToMessagePack)]` with `#[msgpack(map)]`
//! which fixes field names to struct identifiers. `HybridSearchHit` carries
//! its score under a caller-supplied alias (the SELECT `AS <name>` for
//! `rrf_score(...)`), so it implements `ToMessagePack` by hand to write the
//! score under a dynamic key. Without this the alias would be lost and the
//! response would always carry `rrf_score` regardless of what the SQL named it.

use nodedb_types::NativeCell;
use serde::Serialize;

use crate::data::executor::handlers::hybrid_key::HybridFusionKey;

#[derive(Serialize, zerompk::ToMessagePack, zerompk::FromMessagePack)]
#[msgpack(map)]
pub(in crate::data::executor) struct VectorSearchHit {
    pub id: HybridFusionKey,
    pub distance: f32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub doc_id: Option<String>,
    /// Raw msgpack body of the document, populated by the Data Plane only
    /// when `rls_filters` is non-empty so the Control Plane response
    /// translator can evaluate the predicate at the security boundary.
    /// Always `None` for non-RLS queries and stripped before the payload
    /// reaches the client.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub body: Option<Vec<u8>>,
}

#[derive(Serialize, Clone)]
pub(in crate::data::executor) struct DocumentRow {
    pub id: String,
    pub data: serde_json::Value,
}

impl zerompk::ToMessagePack for DocumentRow {
    fn write<W: zerompk::Write>(&self, writer: &mut W) -> zerompk::Result<()> {
        writer.write_map_len(2)?;
        writer.write_string("id")?;
        writer.write_string(&self.id)?;
        writer.write_string("data")?;
        nodedb_types::json_msgpack::JsonValue(self.data.clone()).write(writer)
    }
}

#[derive(Serialize)]
pub(in crate::data::executor) struct NeighborEntry<'a> {
    pub label: &'a str,
    pub node: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<&'a str>,
}

impl zerompk::ToMessagePack for NeighborEntry<'_> {
    fn write<W: zerompk::Write>(&self, writer: &mut W) -> zerompk::Result<()> {
        writer.write_map_len(2usize + self.id.is_some() as usize)?;
        writer.write_string("label")?;
        writer.write_string(self.label)?;
        writer.write_string("node")?;
        writer.write_string(self.node)?;
        if let Some(id) = self.id {
            writer.write_string("id")?;
            writer.write_string(id)?;
        }
        Ok(())
    }
}

/// One `NeighborsMulti` row: `{src, label, node[, id][, properties][, weight]}`.
/// `id` is omitted for simple (`""`) edges. `properties` is present only when
/// the hop returns edge properties, holding the edge's stored property image
/// as MessagePack `bin`. `weight` is omitted unless `with_weights` was asked
/// and the edge's weight is non-default (`!= 1.0`).
pub(in crate::data::executor) struct NeighborMultiEntry<'a> {
    pub src: &'a str,
    pub label: &'a str,
    pub node: &'a str,
    pub id: Option<&'a str>,
    pub properties: Option<&'a [u8]>,
    pub weight: Option<f64>,
}

impl zerompk::ToMessagePack for NeighborMultiEntry<'_> {
    fn write<W: zerompk::Write>(&self, writer: &mut W) -> zerompk::Result<()> {
        let count = 3usize
            + self.id.is_some() as usize
            + self.properties.is_some() as usize
            + self.weight.is_some() as usize;
        writer.write_map_len(count)?;
        writer.write_string("src")?;
        writer.write_string(self.src)?;
        writer.write_string("label")?;
        writer.write_string(self.label)?;
        writer.write_string("node")?;
        writer.write_string(self.node)?;
        if let Some(id) = self.id {
            writer.write_string("id")?;
            writer.write_string(id)?;
        }
        if let Some(properties) = self.properties {
            writer.write_string("properties")?;
            writer.write_binary(properties)?;
        }
        if let Some(weight) = self.weight {
            writer.write_string("weight")?;
            writer.write_f64(weight)?;
        }
        Ok(())
    }
}

#[derive(Serialize)]
pub(in crate::data::executor) struct SubgraphEdge<'a> {
    pub src: &'a str,
    pub label: &'a str,
    pub dst: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<&'a str>,
}

impl zerompk::ToMessagePack for SubgraphEdge<'_> {
    fn write<W: zerompk::Write>(&self, writer: &mut W) -> zerompk::Result<()> {
        writer.write_map_len(3usize + self.id.is_some() as usize)?;
        writer.write_string("src")?;
        writer.write_string(self.src)?;
        writer.write_string("label")?;
        writer.write_string(self.label)?;
        writer.write_string("dst")?;
        writer.write_string(self.dst)?;
        if let Some(id) = self.id {
            writer.write_string("id")?;
            writer.write_string(id)?;
        }
        Ok(())
    }
}

/// Structured response for DML with RETURNING clause.
///
/// Carries one entry per affected row, with the projected column values.
/// The Control Plane decodes this to build a multi-column pgwire QueryResponse
/// (one pgwire field per entry in `columns`).
///
/// Cells are typed `Value`s in plain msgpack (`NativeCell`), so an instant
/// crosses as the instant ext and the JSON transcoder renders the payload as
/// `{"columns": [...], "rows": [[cell, ...], ...]}` with plain cells.
#[derive(zerompk::ToMessagePack, zerompk::FromMessagePack)]
#[msgpack(map)]
pub(crate) struct RowsPayload {
    /// Projected column names (output names, respecting AS aliases).
    pub columns: Vec<String>,
    /// One inner Vec per affected row; each inner Vec has one cell per
    /// column in the same order as `columns`. `Value::Null` denotes SQL NULL
    /// (missing field or a stored null).
    pub rows: Vec<Vec<NativeCell>>,
}

/// The rows of a timeseries ingest the install rejected, reported beside a
/// `RETURNING` row set.
#[derive(Debug, Clone, PartialEq, Eq, zerompk::ToMessagePack, zerompk::FromMessagePack)]
#[msgpack(map)]
pub(crate) struct IngestRejection {
    pub collection: String,
    /// The lines the resolve rejected plus the rows the install rejected.
    pub lines: u64,
}

/// A [`RowsPayload`] that also reports the rows its ingest rejected. Only a
/// timeseries ingest that rejected rows answers this shape.
#[derive(zerompk::ToMessagePack)]
#[msgpack(map)]
pub(crate) struct RejectingRowsPayload {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<NativeCell>>,
    pub rejected: IngestRejection,
}

/// A `RETURNING` reply as the Control Plane reads it: a [`RowsPayload`] or a
/// [`RejectingRowsPayload`].
#[derive(zerompk::FromMessagePack)]
#[msgpack(map)]
pub(crate) struct ReturningRowsReply {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<NativeCell>>,
    #[msgpack(default)]
    pub rejected: Option<IngestRejection>,
}

/// Reply of a staged write whose plan carries a `RETURNING` spec: the rows the
/// write affected, and the projection of the ones the caller's read policy
/// shows. The two differ when the policy hides an affected row.
#[derive(zerompk::ToMessagePack, zerompk::FromMessagePack)]
#[msgpack(map)]
pub(crate) struct StagedReturningReply {
    pub affected: u64,
    /// Encoded [`RowsPayload`].
    pub rows: Vec<u8>,
}

/// Carries the row payload alongside a flag that signals whether the
/// query's `system_as_of` cutoff fell below the oldest tile version on
/// this shard, meaning history was truncated. The shape is identical for
/// both local single-node responses and cluster shard responses.
#[derive(Serialize, zerompk::ToMessagePack, zerompk::FromMessagePack)]
#[msgpack(map)]
pub(crate) struct ArraySliceResponse {
    /// Msgpack-encoded row bytes. Each element is one encoded `Value`.
    pub rows_msgpack: Vec<u8>,
    /// True when `system_as_of` is below the oldest tile version and the
    /// response may be incomplete due to horizon truncation.
    pub truncated_before_horizon: bool,
}

/// Structured response for `ArrayOp::Aggregate` (non-partial path).
///
/// Carries the aggregate row payload plus the horizon-truncation flag.
/// Partial responses (cluster fan-out) use a separate encoding to avoid
/// coupling the partial merge protocol to this struct.
#[derive(Serialize, zerompk::ToMessagePack, zerompk::FromMessagePack)]
#[msgpack(map)]
#[allow(dead_code)]
pub(crate) struct ArrayAggregateResponse {
    /// Msgpack-encoded rows.
    pub rows_msgpack: Vec<u8>,
    /// True when the query's `system_as_of` fell below the oldest tile version.
    pub truncated_before_horizon: bool,
}

/// Hybrid-search hit row.
///
/// `score_field` is the map key under which `rrf_score` is serialized.
/// Defaults to `"rrf_score"` when no SELECT alias was provided. The custom
/// `ToMessagePack` impl writes the score under that dynamic key and optionally
/// attaches the normalized document `body` as MessagePack binary.
pub(in crate::data::executor) struct HybridSearchHit<'a> {
    pub doc_id: &'a str,
    pub score_field: &'a str,
    pub rrf_score: f64,
    pub vector_rank: Option<usize>,
    pub text_rank: Option<usize>,
    pub body: Option<Vec<u8>>,
}

impl<'a> zerompk::ToMessagePack for HybridSearchHit<'a> {
    fn write<W: zerompk::Write>(&self, writer: &mut W) -> zerompk::Result<()> {
        let count = 2usize
            + self.vector_rank.is_some() as usize
            + self.text_rank.is_some() as usize
            + self.body.is_some() as usize;
        writer.write_map_len(count)?;
        writer.write_string("doc_id")?;
        writer.write_string(self.doc_id)?;
        writer.write_string(self.score_field)?;
        writer.write_f64(self.rrf_score)?;
        if let Some(vr) = self.vector_rank {
            writer.write_string("vector_rank")?;
            writer.write_u64(vr as u64)?;
        }
        if let Some(tr) = self.text_rank {
            writer.write_string("text_rank")?;
            writer.write_u64(tr as u64)?;
        }
        if let Some(ref body) = self.body {
            writer.write_string("body")?;
            writer.write_binary(body)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::super::encode::{decode_payload_to_json, encode};
    use super::*;

    #[test]
    fn encode_vector_hits() {
        let hits = vec![
            VectorSearchHit {
                id: HybridFusionKey::for_surrogate(nodedb_types::Surrogate::new(1)),
                distance: 0.5,
                doc_id: None,
                body: None,
            },
            VectorSearchHit {
                id: HybridFusionKey::for_surrogate(nodedb_types::Surrogate::new(2)),
                distance: 0.8,
                doc_id: None,
                body: None,
            },
        ];
        let bytes = encode(&hits).unwrap();
        assert!(!bytes.is_empty());

        let json = decode_payload_to_json(&bytes);
        assert!(json.contains("\"id\""));
        assert!(json.contains("\"distance\""));
    }

    /// A `RowsPayload` transcodes to JSON with plain cells: a typed instant
    /// renders as ISO-8601, an integer as a number, SQL NULL as `null`.
    #[test]
    fn rows_payload_cells_transcode_plain() {
        use nodedb_types::{NdbDateTime, Value};

        let payload = RowsPayload {
            columns: vec!["id".into(), "n".into(), "at".into(), "gone".into()],
            rows: vec![vec![
                NativeCell(Value::String("r1".into())),
                NativeCell(Value::Integer(7)),
                NativeCell(Value::NaiveDateTime(NdbDateTime::from_micros(
                    1_583_402_400_000_000,
                ))),
                NativeCell(Value::Null),
            ]],
        };
        let bytes = zerompk::to_msgpack_vec(&payload).unwrap();
        let json = decode_payload_to_json(&bytes);
        assert_eq!(
            json,
            "{\"columns\":[\"id\",\"n\",\"at\",\"gone\"],\"rows\":[[\"r1\",7,\"2020-03-05T10:00:00.000000Z\",null]]}"
        );

        let back: RowsPayload = zerompk::from_msgpack(&bytes).unwrap();
        assert_eq!(back.columns, payload.columns);
        assert_eq!(back.rows, payload.rows);
    }

    #[test]
    fn encode_hybrid_hit_with_optional_body() {
        use nodedb_types::Value;

        let body = nodedb_types::value_to_msgpack(&Value::Object(
            [("title".to_string(), Value::String("alpha".into()))]
                .into_iter()
                .collect(),
        ))
        .unwrap();
        let hits = vec![
            HybridSearchHit {
                doc_id: "00000001",
                score_field: "score",
                rrf_score: 0.5,
                vector_rank: Some(0),
                text_rank: Some(1),
                body: Some(body.clone()),
            },
            HybridSearchHit {
                doc_id: "__local_2",
                score_field: "score",
                rrf_score: 0.25,
                vector_rank: Some(1),
                text_rank: None,
                body: None,
            },
        ];
        let encoded = encode(&hits).unwrap();
        let Value::Array(rows) = nodedb_types::value_from_msgpack(&encoded).unwrap() else {
            panic!("expected msgpack array");
        };
        assert_eq!(rows.len(), 2);
        let Value::Object(first) = &rows[0] else {
            panic!("expected object");
        };
        assert_eq!(first.get("body"), Some(&Value::Bytes(body)));
        assert_eq!(first.get("score"), Some(&Value::Float(0.5)));
        let Value::Object(second) = &rows[1] else {
            panic!("expected object");
        };
        assert!(!second.contains_key("body"));
    }

    #[test]
    fn neighbor_and_subgraph_omit_optional_id_and_default_weight() {
        let simple_json = decode_payload_to_json(
            &encode(&NeighborEntry {
                label: "KNOWS",
                node: "bob",
                id: None,
            })
            .unwrap(),
        );
        assert_eq!(simple_json, "{\"label\":\"KNOWS\",\"node\":\"bob\"}");

        let parallel_json = decode_payload_to_json(
            &encode(&NeighborEntry {
                label: "BUYS",
                node: "bob",
                id: Some("p1"),
            })
            .unwrap(),
        );
        assert_eq!(
            parallel_json,
            "{\"label\":\"BUYS\",\"node\":\"bob\",\"id\":\"p1\"}"
        );

        let multi_json = decode_payload_to_json(
            &encode(&NeighborMultiEntry {
                src: "alice",
                label: "BUYS",
                node: "bob",
                id: Some("p1"),
                properties: None,
                weight: Some(2.5),
            })
            .unwrap(),
        );
        assert!(multi_json.contains("\"id\":\"p1\""), "{multi_json}");
        assert!(multi_json.contains("\"weight\":2.5"), "{multi_json}");

        let sub_json = decode_payload_to_json(
            &encode(&SubgraphEdge {
                src: "alice",
                label: "BUYS",
                dst: "bob",
                id: Some("p1"),
            })
            .unwrap(),
        );
        assert_eq!(
            sub_json,
            "{\"src\":\"alice\",\"label\":\"BUYS\",\"dst\":\"bob\",\"id\":\"p1\"}"
        );
    }
}
