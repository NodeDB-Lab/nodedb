use super::*;

const TENANT: crate::types::TenantId = crate::types::TenantId::new(7);

#[test]
fn parse_basic_streaming_mv() {
    let query = "SELECT event_type, count(*) AS cnt \
                 FROM orders_stream \
                 GROUP BY event_type";
    let parsed = parse_streaming_mv(query, TENANT).unwrap();
    assert_eq!(parsed.source_stream, "orders_stream");
    assert_eq!(parsed.group_by_columns, vec!["event_type"]);
    assert_eq!(parsed.aggregates.len(), 1);
    assert_eq!(parsed.aggregates[0].function, AggFunction::Count);
    assert_eq!(parsed.aggregates[0].output_name, "cnt");
    assert!(parsed.aggregates[0].input_expr.is_empty());
}

#[test]
fn parse_multi_aggregate() {
    let query = "SELECT count(*) AS cnt, sum(total) AS revenue \
                 FROM orders_stream \
                 GROUP BY event_type";
    let parsed = parse_streaming_mv(query, TENANT).unwrap();
    assert_eq!(parsed.aggregates.len(), 2);
    assert_eq!(parsed.aggregates[1].function, AggFunction::Sum);
    assert_eq!(parsed.aggregates[1].input_expr, "total");
}

#[test]
fn aggregate_alias_after_unicode_expression_preserves_original_offsets() {
    let parsed = parse_streaming_mv(
        "SELECT sum(ﬀﬀ) AS total FROM orders_stream GROUP BY event_type",
        TENANT,
    )
    .expect("streaming aggregate should parse");
    assert_eq!(parsed.aggregates.len(), 1);
    assert_eq!(parsed.aggregates[0].input_expr, "ﬀﬀ");
    assert_eq!(parsed.aggregates[0].output_name, "total");
}

#[test]
fn parse_with_where() {
    let query = "SELECT count(*) AS cnt \
                 FROM orders_stream \
                 WHERE event_type = 'INSERT' \
                 GROUP BY collection";
    let parsed = parse_streaming_mv(query, TENANT).unwrap();
    assert!(parsed.filter_expr.is_some());
    assert!(parsed.filter_expr.unwrap().contains("event_type"));
}

#[test]
fn requires_at_least_one_aggregate() {
    let query = "SELECT status FROM orders_stream GROUP BY status";
    assert!(parse_streaming_mv(query, TENANT).is_err());
}

#[test]
fn requires_from_clause() {
    let query = "SELECT count(*) AS cnt GROUP BY status";
    assert!(parse_streaming_mv(query, TENANT).is_err());
}
