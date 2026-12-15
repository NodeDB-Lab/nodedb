// SPDX-License-Identifier: BUSL-1.1

//! Validation and normalization of the clauses an edge write carries.
//!
//! Split from the handlers so the label guard and the `PROPERTIES` encoding
//! live next to each other rather than at either end of the dispatch flow.

use std::collections::HashMap;

use nodedb_sql::ddl_ast::GraphProperties;

use super::super::super::result::DdlError;
use super::support::ddl_err;

/// Maximum byte length for an edge label string. Keeps a single `TYPE`
/// clause from bloating the CSR label table and the msgpack wire payload.
const MAX_EDGE_LABEL_BYTES: usize = 256;

/// Validate a user-supplied parallel edge identifier (`""` is allowed).
pub(super) fn validate_edge_id_clause(edge_id: &str) -> Result<(), DdlError> {
    nodedb_types::id::validate_edge_id(edge_id)
        .map_err(|e| ddl_err("42601", format!("edge ID is invalid: {e}")))?;
    if crate::control::planner::implicit_edges::is_reserved_edge_id(edge_id) {
        return Err(ddl_err(
            "42601",
            "edge ID is invalid: the `_doc:` prefix is reserved for document edges",
        ));
    }
    Ok(())
}

/// Reject NUL bytes in a graph edge endpoint (`FROM` or `TO`) node identifier.
pub(super) fn validate_node_id_clause(endpoint: &str, node_id: &str) -> Result<(), DdlError> {
    if node_id.contains('\0') {
        return Err(ddl_err(
            "42601",
            format!("edge {endpoint} node ID must not contain NUL bytes"),
        ));
    }
    Ok(())
}

/// Validate a user-supplied edge label. Rejects empty, overlong, and
/// labels containing ASCII control characters (0x00..=0x1F, 0x7F).
///
/// Runs at every DSL ingress so the CSR interner never sees degenerate
/// input — a complement to the `u32` widening of the label id space.
pub(super) fn validate_edge_label(label: &str) -> Result<(), DdlError> {
    if label.is_empty() {
        return Err(ddl_err("42601", "edge TYPE label must not be empty"));
    }
    if label.len() > MAX_EDGE_LABEL_BYTES {
        return Err(ddl_err(
            "42601",
            format!(
                "edge TYPE label is {} bytes; maximum is {MAX_EDGE_LABEL_BYTES}",
                label.len()
            ),
        ));
    }
    if label.chars().any(|c| c.is_control() || c == '\u{007F}') {
        return Err(ddl_err(
            "42601",
            "edge TYPE label must not contain control characters",
        ));
    }
    Ok(())
}

fn properties_to_fields(
    properties: GraphProperties,
) -> Result<HashMap<String, nodedb_types::Value>, DdlError> {
    match properties {
        GraphProperties::None => Ok(HashMap::new()),
        GraphProperties::Quoted(text) => {
            let json: serde_json::Value = sonic_rs::from_str(&text).map_err(|e| {
                ddl_err(
                    "42601",
                    format!("PROPERTIES '{text}' is not valid JSON: {e}"),
                )
            })?;
            match nodedb_types::Value::from(json) {
                nodedb_types::Value::Object(fields) => Ok(fields),
                _ => Err(ddl_err(
                    "42601",
                    format!("PROPERTIES '{text}' must be a JSON object"),
                )),
            }
        }
        GraphProperties::Object(obj_str) => {
            // The graph lexer hands over the balanced `{ … }` and nothing else,
            // so the strict form is the right contract: anything trailing means
            // the statement was misparsed upstream, and saying so beats
            // persisting an edge whose properties silently lost a clause.
            match nodedb_sql::parser::object_literal::parse_object_literal_complete(&obj_str) {
                Some(Ok(fields)) => Ok(fields),
                Some(Err(msg)) => Err(ddl_err(
                    "42601",
                    format!("PROPERTIES object literal error: {msg}"),
                )),
                // The graph lexer emits an object token only for text that
                // opens with `{`. Text that does not is a lexer defect, and
                // storing no properties for it would lose the clause.
                None => Err(DdlError::internal(format!(
                    "PROPERTIES object token '{obj_str}' does not open with '{{'"
                ))),
            }
        }
    }
}

/// Convert parsed `PROPERTIES` and optional `WEIGHT` clauses to the native
/// tagged object stored in `GraphOp::EdgePut`.
pub(super) fn properties_and_weight_to_msgpack(
    properties: GraphProperties,
    weight: Option<f64>,
) -> Result<Vec<u8>, DdlError> {
    let mut fields = properties_to_fields(properties)?;
    if let Some(w) = weight {
        if !w.is_finite() {
            return Err(ddl_err(
                "22023",
                format!("edge WEIGHT must be finite, got {w}"),
            ));
        }
        if fields.contains_key("weight") {
            return Err(ddl_err(
                "42601",
                "specify WEIGHT or weight inside PROPERTIES, not both",
            ));
        }
        fields.insert("weight".to_string(), nodedb_types::Value::Float(w));
    }
    if fields.is_empty() {
        return Ok(Vec::new());
    }
    nodedb_graph::encode_edge_properties(fields)
        .map_err(|e| DdlError::internal(format!("PROPERTIES encode error: {e}")))
}

/// Convert a parsed `PROPERTIES` clause to the native tagged object stored
/// in `GraphOp::EdgePut` (`nodedb_graph::encode_edge_properties`).
#[cfg(test)]
pub(super) fn properties_to_msgpack(properties: GraphProperties) -> Result<Vec<u8>, DdlError> {
    properties_and_weight_to_msgpack(properties, None)
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodedb_types::Value;

    fn decode(bytes: &[u8]) -> Value {
        assert_eq!(
            nodedb_types::ObjectView::new(bytes)
                .expect("object")
                .format(),
            nodedb_types::ObjectFormat::Native,
            "properties store as a native object"
        );
        nodedb_types::decode_object(bytes).expect("native object")
    }

    #[test]
    fn quoted_json_object_stores_a_native_object() {
        let bytes = properties_to_msgpack(GraphProperties::Quoted(
            r#"{"weight": 2.5, "kind": "road"}"#.into(),
        ))
        .expect("encode");
        let Value::Object(fields) = decode(&bytes) else {
            panic!("properties must decode as a map");
        };
        assert_eq!(fields.get("weight"), Some(&Value::Float(2.5)));
        assert_eq!(fields.get("kind"), Some(&Value::String("road".into())));
        assert_eq!(
            nodedb_graph::csr::weights::extract_weight_from_properties(&bytes),
            2.5
        );
    }

    #[test]
    fn object_literal_stores_a_native_object() {
        let bytes =
            properties_to_msgpack(GraphProperties::Object("{weight: 4, owner: 'x'}".into()))
                .expect("encode");
        let Value::Object(fields) = decode(&bytes) else {
            panic!("properties must decode as a map");
        };
        assert_eq!(fields.get("owner"), Some(&Value::String("x".into())));
        assert_eq!(
            nodedb_graph::csr::weights::extract_weight_from_properties(&bytes),
            4.0
        );
    }

    #[test]
    fn absent_properties_store_nothing() {
        assert!(
            properties_to_msgpack(GraphProperties::None)
                .expect("encode")
                .is_empty()
        );
    }

    #[test]
    fn an_object_token_without_an_opening_brace_is_an_internal_error() {
        assert!(properties_to_msgpack(GraphProperties::Object("weight: 4".into())).is_err());
    }

    #[test]
    fn quoted_non_object_is_rejected() {
        assert!(properties_to_msgpack(GraphProperties::Quoted("[1, 2]".into())).is_err());
        assert!(properties_to_msgpack(GraphProperties::Quoted("not json".into())).is_err());
    }

    #[test]
    fn weight_clause_injects_weight_and_rejects_conflict_or_non_finite() {
        let bytes = properties_and_weight_to_msgpack(
            GraphProperties::Object("{price: 10}".into()),
            Some(2.25),
        )
        .expect("encode with WEIGHT");
        assert_eq!(
            nodedb_graph::csr::weights::extract_weight_from_properties(&bytes),
            2.25
        );
        assert!(
            properties_and_weight_to_msgpack(
                GraphProperties::Object("{weight: 1}".into()),
                Some(2.0),
            )
            .is_err()
        );
        assert!(properties_and_weight_to_msgpack(GraphProperties::None, Some(f64::NAN)).is_err());
        assert!(
            properties_and_weight_to_msgpack(GraphProperties::None, Some(f64::INFINITY)).is_err()
        );
        assert!(validate_edge_id_clause("").is_ok());
        assert!(validate_edge_id_clause("purchase-001").is_ok());
        assert!(validate_edge_id_clause("bad\0id").is_err());
        assert!(validate_node_id_clause("FROM", "node-1").is_ok());
        assert!(validate_node_id_clause("FROM", "bad\0src").is_err());
        assert!(validate_node_id_clause("TO", "bad\0dst").is_err());
    }
}
