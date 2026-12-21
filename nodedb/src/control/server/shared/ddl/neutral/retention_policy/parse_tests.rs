use super::*;
use crate::engine::timeseries::retention_policy::types::{ArchiveTarget, RetentionPolicyDef};

#[test]
fn parse_basic_policy() {
    let sql = "CREATE RETENTION POLICY sensor_policy ON sensor_data (\
                RAW RETAIN '7 days', \
                DOWNSAMPLE TO '1 minute' AGGREGATE (AVG(value), MIN(value), MAX(value), COUNT(*)) RETAIN '90 days', \
                DOWNSAMPLE TO '1 hour' AGGREGATE (AVG(value), MIN(value), MAX(value), COUNT(*)) RETAIN '2 years', \
                ARCHIVE TO 's3://bucket/sensor-data/'\
                )";
    let parsed = parse_create_retention_policy(sql).unwrap();
    assert_eq!(parsed.name, "sensor_policy");
    assert_eq!(parsed.collection, "sensor_data");
    assert_eq!(parsed.tiers.len(), 3);

    assert!(parsed.tiers[0].is_raw());
    assert_eq!(parsed.tiers[0].retain_ms, 604_800_000);

    assert_eq!(parsed.tiers[1].resolution_ms, 60_000);
    assert_eq!(parsed.tiers[1].aggregates.len(), 4);
    assert_eq!(parsed.tiers[1].retain_ms, 7_776_000_000);

    assert_eq!(parsed.tiers[2].resolution_ms, 3_600_000);
    assert_eq!(parsed.tiers[2].aggregates.len(), 4);
    assert!(matches!(
        &parsed.tiers[2].archive,
        Some(ArchiveTarget::S3 { url }) if url == "s3://bucket/sensor-data/"
    ));

    assert_eq!(
        parsed.eval_interval_ms,
        RetentionPolicyDef::DEFAULT_EVAL_INTERVAL_MS
    );
}

#[test]
fn collection_after_unicode_policy_name_preserves_original_offsets() {
    let parsed = parse_create_retention_policy(
        "CREATE RETENTION POLICY rpﬀﬀ ON metrics (RAW RETAIN '30 days')",
    )
    .expect("retention policy should parse");
    assert_eq!(parsed.name, "rpﬀﬀ");
    assert_eq!(parsed.collection, "metrics");
}

#[test]
fn parse_with_eval_interval() {
    let sql = "CREATE RETENTION POLICY p1 ON metrics (\
                RAW RETAIN '30 days'\
                ) WITH (EVAL_INTERVAL = '30m')";
    let parsed = parse_create_retention_policy(sql).unwrap();
    assert_eq!(parsed.eval_interval_ms, 1_800_000);
}

#[test]
fn quoted_identifiers_round_trip_and_decode_doubled_quotes() {
    let parsed = parse_create_retention_policy(
        "CREATE RETENTION POLICY \"Policy Name\" ON \"Metrics \"\"Primary\"\"\" (RAW RETAIN '7d')",
    )
    .expect("quoted identifiers parse");
    assert_eq!(parsed.name, "Policy Name");
    assert_eq!(parsed.collection, "Metrics \"Primary\"");
}

#[test]
fn malformed_with_clause_never_falls_back_to_default() {
    for sql in [
        "CREATE RETENTION POLICY p ON metrics (RAW RETAIN '7d') WITH",
        "CREATE RETENTION POLICY p ON metrics (RAW RETAIN '7d') WITH (OTHER = '1h')",
        "CREATE RETENTION POLICY p ON metrics (RAW RETAIN '7d') WITH (EVAL_INTERVAL = 1h)",
        "CREATE RETENTION POLICY p ON metrics (RAW RETAIN '7d') WITH (EVAL_INTERVAL = 'bogus')",
        "CREATE RETENTION POLICY p ON metrics (RAW RETAIN '7d') WITH (EVAL_INTERVAL = '1h', OTHER = '2h')",
        "CREATE RETENTION POLICY p ON metrics (RAW RETAIN '7d') WITH (EVAL_INTERVAL = '1h', EVAL_INTERVAL = '2h')",
        "CREATE RETENTION POLICY p ON metrics (RAW RETAIN '7d') WITH (EVAL_INTERVAL = '1h') trailing",
    ] {
        assert!(parse_create_retention_policy(sql).is_err(), "{sql}");
    }
}

#[test]
fn parse_forever_retain() {
    let sql = "CREATE RETENTION POLICY p1 ON metrics (\
                RAW RETAIN 'forever'\
                )";
    let parsed = parse_create_retention_policy(sql).unwrap();
    assert_eq!(parsed.tiers[0].retain_ms, 0);
}

#[test]
fn parse_errors_no_raw() {
    let sql = "CREATE RETENTION POLICY p1 ON metrics (\
                DOWNSAMPLE TO '1h' AGGREGATE (AVG(v)) RETAIN '30d'\
                )";
    assert!(parse_create_retention_policy(sql).is_err());
}

#[test]
fn parse_errors_empty_body() {
    let sql = "CREATE RETENTION POLICY p1 ON metrics ()";
    assert!(parse_create_retention_policy(sql).is_err());
}

#[test]
fn parse_agg_with_alias() {
    let expr = parse_agg_expr("AVG(temperature) AS avg_temp").unwrap();
    assert!(matches!(expr.function, AggFunction::Avg));
    assert_eq!(expr.source_column, "temperature");
    assert_eq!(expr.output_column, "avg_temp");
}

#[test]
fn parse_agg_auto_alias() {
    let expr = parse_agg_expr("COUNT(*)").unwrap();
    assert!(matches!(expr.function, AggFunction::Count));
    assert_eq!(expr.output_column, "count");
}

#[test]
fn split_commas_respects_parens() {
    let input = "RAW RETAIN '7d', DOWNSAMPLE TO '1m' AGGREGATE (AVG(v), MAX(v)) RETAIN '90d'";
    let parts = split_top_level_commas(input).expect("top-level commas split");
    assert_eq!(parts.len(), 2);
    assert!(parts[0].trim().starts_with("RAW"));
    assert!(parts[1].trim().starts_with("DOWNSAMPLE"));
}

#[test]
fn aggregate_list_does_not_split_commas_inside_quoted_identifiers() {
    let tiers = parse_tiers(
        "RAW RETAIN '7d', DOWNSAMPLE TO '1m' AGGREGATE (AVG(\"value,secondary\"), MAX(value)) RETAIN '1d'",
    )
    .expect("aggregate list parses");
    let aggregates = &tiers[1].aggregates;
    assert_eq!(aggregates.len(), 2);
    assert_eq!(aggregates[0].source_column, "value,secondary");
    assert_eq!(aggregates[1].source_column, "value");

    let expression = parse_agg_expr("AVG(\"value AS secondary\") AS \"Average Value\"")
        .expect("quoted column and alias parse");
    assert_eq!(expression.source_column, "value AS secondary");
    assert_eq!(expression.output_column, "Average Value");
}

#[test]
fn archive_literal_preserves_parenthesis_comma_and_doubled_apostrophe() {
    let parsed = parse_create_retention_policy(
        "CREATE RETENTION POLICY p ON metrics (RAW RETAIN '7d', ARCHIVE TO 's3://bucket/a),part/o''reilly')",
    )
    .expect("quoted archive URL parses");
    assert!(matches!(
        &parsed.tiers[0].archive,
        Some(ArchiveTarget::S3 { url }) if url == "s3://bucket/a),part/o'reilly"
    ));
}

#[test]
fn malformed_quoted_tier_text_is_rejected() {
    for sql in [
        "CREATE RETENTION POLICY p ON metrics (RAW RETAIN '7d)",
        "CREATE RETENTION POLICY p ON metrics (RAW RETAIN '7d', ARCHIVE TO 's3://bucket/o'reilly')",
    ] {
        assert!(parse_create_retention_policy(sql).is_err(), "{sql}");
    }
}

#[test]
fn tiers_enforce_semantic_sequence() {
    for body in [
        "DOWNSAMPLE TO '1m' AGGREGATE (AVG(value)) RETAIN '1d'",
        "RAW RETAIN '7d', RAW RETAIN '1d'",
        "RAW RETAIN '7d', DOWNSAMPLE TO '0ms' AGGREGATE (AVG(value)) RETAIN '1d'",
        "RAW RETAIN '7d', ARCHIVE TO 's3://bucket/one', ARCHIVE TO 's3://bucket/two'",
        "RAW RETAIN '7d', ARCHIVE TO 's3://bucket/path', DOWNSAMPLE TO '1m' AGGREGATE (AVG(value)) RETAIN '1d'",
    ] {
        assert!(parse_tiers(body).is_err(), "{body}");
    }
}

#[test]
fn tiers_reject_keyword_prefixes_and_ignored_junk() {
    for body in [
        "RAWX RETAIN '7d'",
        "DOWNSAMPLEX TO '1m' AGGREGATE (AVG(value)) RETAIN '1d'",
        "DOWNSAMPLE TO '1m' AGGREGATE (AVG(value)) unexpected RETAIN '1d'",
        "RAW RETAIN '7d' trailing",
        "ARCHIVE TO 's3://bucket/path' trailing",
    ] {
        assert!(parse_tiers(body).is_err(), "{body}");
    }
}
