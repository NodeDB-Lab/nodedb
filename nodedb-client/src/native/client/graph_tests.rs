// SPDX-License-Identifier: Apache-2.0

use super::*;
use nodedb_types::value::Value;

fn stat_columns() -> Vec<String> {
    GraphStats::EXPECTED_COLUMNS
        .iter()
        .map(|s| s.to_string())
        .collect()
}

#[test]
fn parse_multi_row_returns_all_entries() {
    let columns = stat_columns();
    let labels_a = r#"[{"label":"FOLLOWS","count":4}]"#;
    let labels_b = r#"[{"label":"LIKES","count":2}]"#;
    let rows = vec![
        vec![
            Value::String("graph_a".into()),
            Value::Integer(8),
            Value::Integer(4),
            Value::Integer(1),
            Value::String(labels_a.into()),
        ],
        vec![
            Value::String("graph_b".into()),
            Value::Integer(4),
            Value::Integer(2),
            Value::Integer(1),
            Value::String(labels_b.into()),
        ],
    ];
    let result = parse_native_graph_stats(&columns, &rows).unwrap();
    assert_eq!(result.len(), 2);
    assert_eq!(result[0].collection, "graph_a");
    assert_eq!(result[0].edge_count, 4);
    assert_eq!(result[1].collection, "graph_b");
    assert_eq!(result[1].edge_count, 2);
}

#[test]
fn parse_empty_rows_returns_empty_vec() {
    let columns = stat_columns();
    let result = parse_native_graph_stats(&columns, &[]).unwrap();
    assert!(result.is_empty());
}

#[test]
fn parse_wrong_columns_errors() {
    let columns = vec!["bad".to_string()];
    let err = parse_native_graph_stats(&columns, &[]).unwrap_err();
    assert!(err.to_string().contains("unexpected columns"));
}

#[test]
fn parse_no_columns_no_rows_returns_empty_vec() {
    let result = parse_native_graph_stats(&[], &[]).unwrap();
    assert!(result.is_empty());
}

#[test]
fn build_sql_collection_only() {
    let sql = build_native_graph_stats_sql(Some("social"), None);
    assert_eq!(sql, "SHOW GRAPH STATS 'social'");
}

#[test]
fn build_sql_tenant_wide() {
    let sql = build_native_graph_stats_sql(None, None);
    assert_eq!(sql, "SHOW GRAPH STATS");
}

#[test]
fn build_sql_as_of() {
    let sql = build_native_graph_stats_sql(Some("g"), Some(999));
    assert_eq!(sql, "SHOW GRAPH STATS 'g' AS OF SYSTEM TIME 999");
}

#[tokio::test]
#[allow(deprecated)]
async fn graph_delete_edge_rejects_nonzero_seq() {
    let client = NativeClient::connect_as(
        "127.0.0.1:1",
        nodedb_types::protocol::AuthMethod::Trust {
            username: "test".into(),
        },
    );
    let edge_id = EdgeId::try_with_seq(
        NodeId::try_new("alice").expect("valid"),
        NodeId::try_new("bob").expect("valid"),
        "KNOWS",
        1,
    )
    .expect("valid");
    let err = client
        .graph_delete_edge_impl("social", &edge_id)
        .await
        .expect_err("non-zero seq must be rejected");
    assert_eq!(err.code(), nodedb_types::error::ErrorCode::BAD_REQUEST);
    assert!(err.message().contains("seq must be 0"));
}

#[tokio::test]
#[allow(deprecated)]
async fn graph_delete_edges_rejects_nonzero_seq() {
    let client = NativeClient::connect_as(
        "127.0.0.1:1",
        nodedb_types::protocol::AuthMethod::Trust {
            username: "test".into(),
        },
    );
    let edge_id = EdgeId::try_with_seq(
        NodeId::try_new("alice").expect("valid"),
        NodeId::try_new("bob").expect("valid"),
        "KNOWS",
        2,
    )
    .expect("valid");
    let err = client
        .graph_delete_edges_impl("social", &[edge_id])
        .await
        .expect_err("non-zero seq must be rejected");
    assert_eq!(err.code(), nodedb_types::error::ErrorCode::BAD_REQUEST);
    assert!(err.message().contains("seq must be 0"));
}
