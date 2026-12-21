use super::*;
use crate::engine::timeseries::retention_policy::TierDef;
use nodedb_types::MAX_COLLECTION_NAME_BYTES;

fn tier(tier_index: u32, resolution_ms: u64) -> TierDef {
    TierDef {
        tier_index,
        resolution_ms,
        aggregates: Vec::new(),
        retain_ms: 0,
        archive: None,
    }
}

fn policy(name: String) -> RetentionPolicyDef {
    RetentionPolicyDef {
        database_id: 0,
        tenant_id: 1,
        name,
        collection: "metrics".into(),
        tiers: vec![tier(0, 0), tier(1, 60_000)],
        auto_tier: false,
        enabled: true,
        eval_interval_ms: 0,
        owner: "admin".into(),
        created_at: 0,
    }
}

/// A policy whose tier aggregate name passes the collection name limit
/// refuses with SQLSTATE 54000. One whose name fits passes.
#[test]
fn a_tier_name_over_the_collection_name_limit_refuses() {
    let fits = policy("p".repeat(16));
    check_tier_names(&fits).expect("a short policy name");
    let derived = fits.aggregate_name(1).len() - 16;
    let over = policy("p".repeat(MAX_COLLECTION_NAME_BYTES - derived + 1));
    let refused = check_tier_names(&over).expect_err("refused");
    assert!(
        matches!(
            refused,
            crate::Error::DataPlane(
                crate::bridge::envelope::ErrorCode::ProgramLimitExceeded { .. }
            )
        ),
        "{refused:?}"
    );
    let at = policy("p".repeat(MAX_COLLECTION_NAME_BYTES - derived));
    check_tier_names(&at).expect("a tier name at the limit");
}

#[test]
fn reconstructed_sql_quotes_identifier_and_interval_inputs() {
    let sql = assemble_retention_parser_input(
        "policy\"; DROP TABLE audit_log; --",
        "metrics\"; DELETE FROM audit_log; --",
        "RAW RETAIN '7d'",
        Some("1h'; DELETE FROM audit_log; --"),
    );

    assert_eq!(
        sql,
        "CREATE RETENTION POLICY \"policy\"\"; DROP TABLE audit_log; --\" ON \"metrics\"\"; DELETE FROM audit_log; --\" (RAW RETAIN '7d') WITH (EVAL_INTERVAL = '1h''; DELETE FROM audit_log; --')"
    );
    assert!(super::parse_create_retention_policy(&sql).is_err());
}

#[test]
fn reconstructed_sql_preserves_structured_body_without_eval_interval() {
    let sql = assemble_retention_parser_input(
        "Policy Name",
        "Metrics \"Primary\"",
        "RAW RETAIN '7d'",
        None,
    );
    assert_eq!(
        sql,
        "CREATE RETENTION POLICY \"Policy Name\" ON \"Metrics \"\"Primary\"\"\" (RAW RETAIN '7d')"
    );
    let parsed = super::parse_create_retention_policy(&sql).expect("reconstructed SQL parses");
    assert_eq!(parsed.name, "Policy Name");
    assert_eq!(parsed.collection, "Metrics \"Primary\"");
}
