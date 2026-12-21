use super::*;
use nodedb_sql::ddl_ast::GraphProperties;
use nodedb_types::NodeId;

fn spec(src: &str, dst: &str) -> GraphEdgeSpec {
    GraphEdgeSpec {
        src: src.to_string(),
        label: "KNOWS".to_string(),
        dst: dst.to_string(),
        id: GraphEdgeId::Default,
        properties: GraphProperties::None,
        weight: None,
        valid_from_ms: None,
        valid_until_ms: None,
    }
}

#[test]
fn edge_inserts_reject_nul_bytes_in_endpoints() {
    let err = edge_inserts_from_specs(vec![spec("a\0b", "c")])
        .expect_err("src NUL byte must be rejected");
    assert_eq!(err.sqlstate, "42601");

    let err = edge_inserts_from_specs(vec![spec("a", "b\0c")])
        .expect_err("dst NUL byte must be rejected");
    assert_eq!(err.sqlstate, "42601");

    let err = edge_inserts_from_writes(vec![EdgeWrite {
        src: NodeId::from_validated("a\0x".to_string()),
        label: "KNOWS".to_string(),
        dst: NodeId::from_validated("y".to_string()),
        edge_id: String::new(),
        properties: std::collections::HashMap::new(),
        valid_from_ms: None,
        valid_until_ms: None,
    }])
    .expect_err("native EdgeWrite src NUL byte must be rejected");
    assert_eq!(err.sqlstate, "42601");
}

#[test]
fn edge_inserts_reject_the_reserved_document_edge_prefix() {
    let mut explicit = spec("a", "b");
    explicit.id = GraphEdgeId::Explicit("_doc:7".to_string());
    let err = edge_inserts_from_specs(vec![explicit])
        .expect_err("a GRAPH INSERT EDGE ID in the reserved range must be rejected");
    assert_eq!(err.sqlstate, "42601");

    let err = edge_inserts_from_writes(vec![EdgeWrite {
        src: NodeId::from_validated("a".to_string()),
        label: "KNOWS".to_string(),
        dst: NodeId::from_validated("b".to_string()),
        edge_id: "_doc:7".to_string(),
        properties: std::collections::HashMap::new(),
        valid_from_ms: None,
        valid_until_ms: None,
    }])
    .expect_err("a native EdgeWrite ID in the reserved range must be rejected");
    assert_eq!(err.sqlstate, "42601");
}
