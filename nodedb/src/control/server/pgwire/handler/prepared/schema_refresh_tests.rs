use super::*;
use crate::control::server::response_shape::types::DdlColType;

fn col(name: &str, ty: DdlColType) -> ResultColumn {
    ResultColumn {
        name: name.to_owned(),
        lookup_key: name.to_owned(),
        ty,
    }
}

fn stamp(name: &str, inc: u64, ver: u64) -> CollectionStamp {
    CollectionStamp {
        name: name.to_owned(),
        incarnation: nodedb_types::Hlc::new(inc, 0),
        descriptor_version: ver,
    }
}

#[test]
fn compatibility_detects_ddl_column_type_and_open_star_recreate() {
    let base_closed = ResultSignature {
        columns: vec![col("id", DdlColType::Text), col("n", DdlColType::Int4)],
        is_star: true,
        expanded: true,
        declared_key: Some("id".into()),
        collection_stamps: vec![stamp("st", 10, 1)],
    };
    assert!(check_result_compatibility(&base_closed, &base_closed, false).is_ok());

    let added_col = ResultSignature {
        columns: vec![
            col("id", DdlColType::Text),
            col("n", DdlColType::Int4),
            col("extra", DdlColType::Text),
        ],
        collection_stamps: vec![stamp("st", 10, 2)],
        ..base_closed.clone()
    };
    let err = check_result_compatibility(&base_closed, &added_col, false).unwrap_err();
    assert!(err.to_string().contains("0A000"), "{err}");

    let retyped_col = ResultSignature {
        columns: vec![col("id", DdlColType::Text), col("n", DdlColType::Int8)],
        collection_stamps: vec![stamp("st", 10, 2)],
        ..base_closed.clone()
    };
    let err = check_result_compatibility(&base_closed, &retyped_col, false).unwrap_err();
    assert!(err.to_string().contains("0A000"), "{err}");

    let schemaless_v1 = ResultSignature {
        columns: vec![col("id", DdlColType::Text)],
        is_star: true,
        expanded: false,
        declared_key: Some("id".into()),
        collection_stamps: vec![stamp("rs", 100, 1)],
    };
    let schemaless_recreated = ResultSignature {
        collection_stamps: vec![stamp("rs", 200, 1)],
        ..schemaless_v1.clone()
    };
    let err = check_result_compatibility(&schemaless_v1, &schemaless_recreated, true).unwrap_err();
    assert!(err.to_string().contains("0A000"), "{err}");
}

#[test]
fn compatibility_ignores_param_derived_drift_without_ddl() {
    let describe_enc = ResultSignature {
        columns: vec![col("pg_encoding_to_char(NULL)", DdlColType::Text)],
        is_star: false,
        expanded: false,
        declared_key: None,
        collection_stamps: Vec::new(),
    };
    let execute_enc = ResultSignature {
        columns: vec![col("pg_encoding_to_char(6)", DdlColType::Text)],
        ..describe_enc.clone()
    };
    assert!(check_result_compatibility(&describe_enc, &execute_enc, false).is_ok());

    let describe_param = ResultSignature {
        columns: vec![col("$1 + 1", DdlColType::Text)],
        is_star: false,
        expanded: false,
        declared_key: None,
        collection_stamps: vec![stamp("st", 10, 1)],
    };
    let execute_param = ResultSignature {
        columns: vec![col("2147483647 + 1", DdlColType::Int8)],
        ..describe_param.clone()
    };
    assert!(check_result_compatibility(&describe_param, &execute_param, false).is_ok());
}

#[test]
fn analysis_error_reporting_follows_parse_refusal_rules() {
    let missing_tbl = crate::Error::CollectionNotFound {
        tenant_id: crate::types::TenantId::new(1),
        collection: "st".into(),
    };
    assert!(should_report_analysis_error(
        &missing_tbl,
        "SELECT * FROM st WHERE id = $1",
        false
    ));
    assert!(!should_report_analysis_error(
        &missing_tbl,
        "SHOW COLLECTIONS",
        true
    ));
}
